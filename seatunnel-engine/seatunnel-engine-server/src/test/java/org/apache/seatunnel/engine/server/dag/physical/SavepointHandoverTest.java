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

package org.apache.seatunnel.engine.server.dag.physical;

import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.PipelineExecutionState;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.dag.physical.SavepointHandover.Phase;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.AdditionalAnswers;
import org.mockito.Mockito;

import com.hazelcast.map.IMap;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;

class SavepointHandoverTest {
    private static final long JOB = 17L;
    private final Map<Object, Object> records = new ConcurrentHashMap<>();
    private final IMap<Object, Object> states =
            Mockito.mock(IMap.class, AdditionalAnswers.delegatesTo(records));
    private final UUID request = UUID.randomUUID();
    private final JobMaster master = Mockito.mock(JobMaster.class, Mockito.RETURNS_DEEP_STUBS);
    private final CompletableFuture<PipelineExecutionState> pipelineEnd = new CompletableFuture<>();

    @BeforeEach
    void setUp() {
        Mockito.doNothing().when(states).lock(JOB);
        Mockito.doNothing().when(states).unlock(JOB);
        records.put(JOB, JobStatus.RUNNING);
    }

    private SavepointHandover owner() {
        return new SavepointHandover(states, JOB, 42L, () -> true, ignored -> {});
    }

    private PhysicalPlan plan() {
        Mockito.doAnswer(call -> records.put(call.getArgument(0), call.getArgument(1)))
                .when(states)
                .set(Mockito.any(), Mockito.any());
        ExecutorService direct = Mockito.mock(ExecutorService.class);
        Mockito.doAnswer(
                        call -> {
                            call.getArgument(0, Runnable.class).run();
                            return null;
                        })
                .when(direct)
                .execute(Mockito.any());
        Mockito.when(master.getExecutorService()).thenReturn(direct);
        Mockito.when(master.getRegistrationId()).thenReturn(42L);
        Mockito.when(master.isSavepointOwner()).thenReturn(true);
        SubPlan pipeline = Mockito.mock(SubPlan.class);
        Mockito.when(pipeline.initStateFuture())
                .thenReturn(new PassiveCompletableFuture<>(pipelineEnd));
        JobImmutableInformation info = Mockito.mock(JobImmutableInformation.class);
        Mockito.when(info.getJobId()).thenReturn(JOB);
        Mockito.when(info.getJobConfig()).thenReturn(new JobConfig());
        IMap<Object, Long[]> timestamps = Mockito.mock(IMap.class);
        Mockito.when(timestamps.get(JOB)).thenReturn(new Long[JobStatus.values().length]);
        PhysicalPlan plan =
                new PhysicalPlan(List.of(pipeline), direct, info, 1L, states, timestamps);
        plan.setJobMaster(master);
        return plan;
    }

    @Test
    void cancelAfterLastCallbackDoesNotWaitForAReceipt() {
        PhysicalPlan plan = plan();
        var finished = plan.initStateFuture();
        plan.startJob();
        plan.prepareSavepoint(request);
        plan.issueSavepoint(request);
        pipelineEnd.complete(new PipelineExecutionState(1, PipelineStatus.FINISHED, null));
        Assertions.assertFalse(finished.isDone());
        plan.cancelJob();
        Assertions.assertEquals(JobStatus.CANCELED, plan.getJobStatus());
        Assertions.assertTrue(finished.isDone());
        Assertions.assertFalse(plan.resolveSavepoint(request, true, false));
    }

    @Test
    void retiredFailureCallbackCannotChangeTheReplacementJob() {
        PhysicalPlan plan = plan();
        plan.initStateFuture();
        plan.prepareSavepoint(request);
        plan.issueSavepoint(request);
        Mockito.when(master.isSavepointOwner()).thenReturn(false);
        records.put(JOB, JobStatus.RUNNING);
        pipelineEnd.complete(new PipelineExecutionState(1, PipelineStatus.FAILED, "retired"));
        Assertions.assertEquals(JobStatus.RUNNING, plan.getJobStatus());
    }

    @Test
    void onlyAnOutstandingSavepointResumesFailureAfterAnotherElection() {
        PhysicalPlan successor = plan();
        records.put(JOB, JobStatus.FAILING);
        successor.recoverSavepoint();
        Assertions.assertFalse(successor.blocksPipelineRetry());
        records.put(JOB, JobStatus.RUNNING);
        SavepointHandover sender = owner();
        sender.prepare(request);
        sender.issue(request);
        sender.resolve(request, Phase.WITHDRAWN);
        records.put(JOB, JobStatus.FAILING);
        successor.recoverSavepoint();
        Assertions.assertFalse(successor.blocksPipelineRetry());
        records.put(JOB, JobStatus.RUNNING);
        UUID retry = UUID.randomUUID();
        sender.prepare(retry);
        sender.issue(retry);
        owner().recover();
        successor.recoverSavepoint();
        Assertions.assertTrue(successor.blocksPipelineRetry());
    }

    @Test
    void takeoverWithdrawsUnsentRequestAndRejectsTheOldSender() {
        SavepointHandover previous = owner();
        previous.prepare(request);
        SavepointHandover successor = owner();
        Assertions.assertEquals(Phase.WITHDRAWN, successor.recover());
        Assertions.assertEquals(JobStatus.RUNNING, records.get(JOB));

        UUID replacement = UUID.randomUUID();
        successor.prepare(replacement);
        Assertions.assertThrows(SeaTunnelEngineException.class, () -> previous.issue(request));
        successor.issue(replacement);
        Assertions.assertFalse(previous.resolve(request, Phase.CONFIRMED));
        Assertions.assertTrue(successor.resolve(replacement, Phase.CONFIRMED));
        Assertions.assertEquals(Phase.CONFIRMED, owner().recover());
        Assertions.assertEquals(Phase.CONFIRMED, owner().recover());
        Assertions.assertEquals(JobStatus.DOING_SAVEPOINT, records.get(JOB));
    }

    @Test
    void twoElectionsCannotTurnPartialSuccessIntoAConfirmedSavepoint() {
        SavepointHandover previous = owner();
        previous.prepare(request);
        previous.issue(request);
        Assertions.assertEquals(Phase.UNCERTAIN, owner().recover());
        Assertions.assertNull(owner().recover());
        Assertions.assertFalse(previous.resolve(request, Phase.CONFIRMED));
        Assertions.assertEquals(JobStatus.FAILING, records.get(JOB));
    }

    @Test
    void cleanupOfPreviousRegistrationCannotRemoveReplacementReceipt() {
        SavepointHandover previous = owner();
        previous.prepare(request);
        previous.issue(request);
        Assertions.assertTrue(previous.resolve(request, Phase.CONFIRMED));
        records.put(JOB, JobStatus.RUNNING);
        SavepointHandover replacement =
                new SavepointHandover(states, JOB, 43L, () -> true, ignored -> {});
        replacement.prepare(UUID.randomUUID());
        records.remove(previous.getKey());
        Assertions.assertEquals(Phase.WITHDRAWN, replacement.recover());
    }

    @Test
    void missingOrCorruptDecisionNeverAuthorizesResume() {
        for (Object evidence : new Object[] {null, "invalid/CONFIRMED", JobStatus.RUNNING}) {
            records.put(JOB, JobStatus.DOING_SAVEPOINT);
            if (evidence != null) {
                records.put(owner().getKey(), evidence);
            }
            Assertions.assertEquals(Phase.UNCERTAIN, owner().recover());
            Assertions.assertEquals(JobStatus.FAILING, records.get(JOB));
        }
    }

    @Test
    void cancellationWinsAgainstLateConfirmationAndRecovery() {
        SavepointHandover previous = owner();
        previous.prepare(request);
        previous.issue(request);
        records.put(JOB, JobStatus.CANCELING);
        Assertions.assertFalse(previous.resolve(request, Phase.CONFIRMED));
        Assertions.assertNull(owner().recover());
        Assertions.assertEquals(JobStatus.CANCELING, records.get(JOB));
    }

    @Test
    void lostWriteRepliesAreResolvedByReadingTheExactRequest() {
        SavepointHandover receipt = owner();
        Mockito.doAnswer(
                        invocation -> {
                            Assertions.assertTrue(
                                    records.replace(
                                            invocation.getArgument(0),
                                            invocation.getArgument(1),
                                            invocation.getArgument(2)));
                            throw new IllegalStateException("reply lost");
                        })
                .when(states)
                .replace(Mockito.any(), Mockito.any(), Mockito.any());
        receipt.prepare(request);
        receipt.issue(request);
        Assertions.assertTrue(receipt.resolve(request, Phase.WITHDRAWN));
        Assertions.assertEquals(JobStatus.RUNNING, records.get(JOB));
        UUID next = UUID.randomUUID();
        receipt.prepare(next);
        receipt.issue(next);
        Assertions.assertTrue(receipt.resolve(next, Phase.CONFIRMED));
        Assertions.assertEquals(Phase.CONFIRMED, owner().recover());
    }
}
