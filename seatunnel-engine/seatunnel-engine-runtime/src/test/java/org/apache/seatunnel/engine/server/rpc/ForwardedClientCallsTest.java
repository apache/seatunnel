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

import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.protocol.MemberClientProtocol.Command;
import org.apache.seatunnel.engine.protocol.MemberRpcFrame;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.JobDispatcher;
import org.apache.seatunnel.engine.server.master.JobController;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletionStage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class ForwardedClientCallsTest {
    private final EngineMember member = mock(EngineMember.class);
    private final JobDispatcher coordinator = mock(JobDispatcher.class);

    @Test
    void defersForceCancellationAndPreservesItsCompletion() throws Exception {
        long id = Long.MAX_VALUE;
        Callable<CompletionStage<?>> action =
                decode(
                        Command.CANCEL,
                        out -> {
                            out.writeLong(id);
                            out.writeBoolean(true);
                        });
        verifyNoInteractions(member);
        when(member.getCoordinatorService()).thenReturn(coordinator);
        PassiveCompletableFuture<Void> stopped = new PassiveCompletableFuture<>();
        when(coordinator.stopJob(id)).thenReturn(stopped);
        assertSame(stopped, action.call());
    }

    @Test
    void pollsRunningJobsWithoutBlockingTheMemberTransport() throws Exception {
        when(member.getCoordinatorService()).thenReturn(coordinator);
        JobController running = mock(JobController.class);
        when(coordinator.getJobMaster(9L)).thenReturn(running);
        CompletableFuture<JobResult> finished = new CompletableFuture<>();
        when(running.getJobMasterCompleteFuture())
                .thenReturn(new PassiveCompletableFuture<>(finished));
        Callable<CompletionStage<?>> poll = decode(Command.WAIT, out -> out.writeLong(9));
        assertNull(poll.call().toCompletableFuture().getNow(null));
        JobResult result = new JobResult(JobStatus.FINISHED);
        finished.complete(result);
        when(coordinator.waitForJobComplete(9))
                .thenReturn(new PassiveCompletableFuture<>(finished));
        assertEquals(result, poll.call().toCompletableFuture().getNow(null));
    }

    @Test
    void rejectsInvalidCheckpointStatusBeforeCallingTheService() {
        assertThrows(
                IOException.class,
                () ->
                        decode(
                                Command.CHECKPOINT_HISTORY,
                                out -> {
                                    out.writeLong(12);
                                    out.writeBoolean(false);
                                    out.writeInt(10);
                                    out.writeInt(Integer.MAX_VALUE);
                                }));
        verifyNoInteractions(member);
    }

    private Callable<CompletionStage<?>> decode(Command command, MemberRpcFrame.Writer writer)
            throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        writer.write(new DataOutputStream(bytes));
        return ForwardedClientCalls.decode(
                member,
                command,
                new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    }
}
