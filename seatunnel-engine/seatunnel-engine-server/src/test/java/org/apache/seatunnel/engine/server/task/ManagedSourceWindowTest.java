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

package org.apache.seatunnel.engine.server.task;

import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ManagedSourceRuntimeConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** A bounded job cannot depend on a periodic checkpoint to release its only assignment credit. */
class ManagedSourceWindowTest extends AbstractSeaTunnelServerTest<ManagedSourceWindowTest> {
    @Override
    public SeaTunnelConfig loadSeaTunnelConfig() {
        SeaTunnelConfig config = super.loadSeaTunnelConfig();
        config.getEngineConfig().setTaskExecutionThreadShareMode(ThreadShareMode.OFF);
        ManagedSourceRuntimeConfig runtime =
                config.getEngineConfig().getManagedSourceRuntimeConfig();
        runtime.setEnabled(true);
        runtime.setReaderMailboxMaxCommands(runtime.getReaderReservedControlCommands() + 1);
        runtime.setAssignmentTrackerMaxEntries(1);
        runtime.setMaxCommandPayloadBytes(1024);
        return config;
    }

    @Test
    void finishesWithoutPeriodicCheckpointsWithOneAssignmentCredit() throws Exception {
        long job = 11557004L;
        startJob(job, "managed_source_window.conf", false);
        JobResult result =
                server.getCoordinatorService().waitForJobComplete(job).get(60, TimeUnit.SECONDS);
        assertEquals(JobStatus.FINISHED, result.getStatus(), result::toString);
        long output =
                server.getCoordinatorService().getJobMetrics(job).getMetrics()
                        .getOrDefault("SinkWriteCount", Collections.emptyList()).stream()
                        .mapToLong(metric -> ((Number) metric.value()).longValue())
                        .sum();
        // FakeSource creates row.num rows per parallel reader.
        assertEquals(3 * 40000L, output);
    }
}
