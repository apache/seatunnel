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

package org.apache.seatunnel.engine.server.checkpoint;

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.apache.seatunnel.engine.common.Constant.IMAP_OWNED_SLOT_PROFILES;
import static org.awaitility.Awaitility.await;

@DisabledOnOs(OS.WINDOWS)
public class CheckpointErrorRestoreEndTest
        extends AbstractSeaTunnelServerTest<CheckpointErrorRestoreEndTest> {
    public static String STREAM_CONF_WITH_ERROR_PATH =
            "batch_fakesource_to_inmemory_with_commit_error.conf";
    /**
     * The commit-error batch job restores three times before reaching the final FAILED state, so
     * the related regression tests share the same 240-second upper bound.
     */
    public static final long RESTORE_TO_FAILED_TIMEOUT_SECONDS = 240L;

    @Test
    public void testCheckpointRestoreToFailEnd() {
        long jobId = System.currentTimeMillis();
        startJob(jobId, STREAM_CONF_WITH_ERROR_PATH, false);

        JobMaster jobMaster = server.getCoordinatorService().getJobMaster(jobId);
        Assertions.assertEquals(1, jobMaster.getPhysicalPlan().getPipelineList().size());
        await().atMost(RESTORE_TO_FAILED_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        3,
                                        jobMaster
                                                .getPhysicalPlan()
                                                .getPipelineList()
                                                .get(0)
                                                .getPipelineRestoreNum()));
        await().atMost(RESTORE_TO_FAILED_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.FAILED,
                                        server.getCoordinatorService().getJobStatus(jobId)));
    }

    /** A rejected task-error report must cancel real tasks, not only complete a local future. */
    @Test
    public void testRejectedTaskReportFailsJobAndCleansAssignments() throws Exception {
        long jobId = System.currentTimeMillis();
        startJob(jobId, "stream_fake_to_console_checkpoint_barrier_trigger_error.conf", false);
        await().atMost(120, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        server.getCoordinatorService().getJobStatus(jobId)));
        JobMaster master = server.getCoordinatorService().getJobMaster(jobId);
        SubPlan pipeline = master.getPhysicalPlan().getPipelineList().get(0);
        CheckpointCoordinator coordinator =
                master.getCheckpointManager()
                        .getCheckpointCoordinator(pipeline.getPipelineLocation().getPipelineId());
        CheckpointPlan plan = (CheckpointPlan) ReflectionUtils.getField(coordinator, "plan").get();
        ExecutorService original =
                (ExecutorService) ReflectionUtils.getField(coordinator, "executorService").get();
        ExecutorService rejected = Executors.newSingleThreadExecutor();
        rejected.shutdownNow();
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        nodeEngine
                                                .getHazelcastInstance()
                                                .getMap(IMAP_OWNED_SLOT_PROFILES)
                                                .containsKey(pipeline.getPipelineLocation())));
        try {
            ReflectionUtils.setField(coordinator, "executorService", rejected);
            // Go through the actual Hazelcast operation thread and JobMaster cancellation path.
            nodeEngine
                    .getOperationService()
                    .invokeOnTarget(
                            SeaTunnelServer.SERVICE_NAME,
                            new CheckpointErrorReportOperation(
                                    plan.getPipelineSubtasks().iterator().next(),
                                    new IllegalStateException("rejected restore error regression")),
                            nodeEngine.getThisAddress())
                    .get(10, TimeUnit.SECONDS);
            await().atMost(120, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.FAILED,
                                        server.getCoordinatorService().getJobStatus(jobId));
                                Assertions.assertNull(
                                        server.getCoordinatorService().getJobMaster(jobId));
                                Assertions.assertFalse(
                                        nodeEngine
                                                .getHazelcastInstance()
                                                .getMap(IMAP_OWNED_SLOT_PROFILES)
                                                .containsKey(pipeline.getPipelineLocation()));
                            });
        } finally {
            ReflectionUtils.setField(coordinator, "executorService", original);
        }
    }
}
