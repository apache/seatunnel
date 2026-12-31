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

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.resource.process.SeaTunnelProcessWorker;
import org.apache.seatunnel.resource.process.worker.TaskIpcListener;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.List;
import java.util.Map;

/** Prepare FINISHED attempts before measuring slot returns. No task or child JVM is started. */
public final class RetainedTaskGroups {
    private final Object manager;
    private final Map<?, ?> jobs;
    private final MethodHandle deployment;
    private final MethodHandle claim;
    private long executionId;

    public RetainedTaskGroups(SeaTunnelProcessWorker worker) throws ReflectiveOperationException {
        manager = ReflectionUtils.getField(worker, "manager").orElseThrow();
        jobs = (Map<?, ?>) ReflectionUtils.getField(manager, "jobs").orElseThrow();
        String prefix = SeaTunnelProcessWorker.class.getPackageName() + ".";
        Class<?> attempt = Class.forName(prefix + "TaskGroupDeployment");
        Class<?> allocation = Class.forName(prefix + "JobAllocation");
        MethodHandles.Lookup lookup =
                MethodHandles.privateLookupIn(attempt, MethodHandles.lookup());
        deployment =
                lookup.findConstructor(
                        attempt,
                        MethodType.methodType(
                                void.class, TaskGroupImmutableInformation.class, String.class));
        claim = lookup.findVirtual(allocation, "claim", MethodType.methodType(attempt, attempt));
    }

    /** A new execution supersedes the preceding terminal receipt at the same location. */
    public void finish(SlotProfile[] grants) throws Throwable {
        TaskIpcListener job;
        synchronized (manager) {
            job = (TaskIpcListener) jobs.get(grants[0].getOwnerJobID());
        }
        for (int i = 0; i < grants.length; i++) {
            long jobId = grants[i].getOwnerJobID();
            TaskGroupLocation group = new TaskGroupLocation(jobId, 1, i);
            TaskGroupImmutableInformation info =
                    new TaskGroupImmutableInformation(
                            jobId,
                            ++executionId,
                            TaskGroupType.DEFAULT,
                            group,
                            "finished",
                            List.of(),
                            List.of(),
                            List.of());
            Object attempt = deployment.invoke(info, grants[i].getSequence());
            claim.invoke(job, attempt);
            job.onStatus(executionId, new TaskExecutionState(group, ExecutionState.FINISHED));
        }
    }
}
