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

import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.runtime.WorkerExecutionMode;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.NoEnoughResourceException;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import com.hazelcast.cluster.Address;
import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.Logger;
import lombok.NonNull;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;

public class ResourceUtils {

    private static final ILogger LOGGER = Logger.getLogger(ResourceUtils.class);

    public static Map<TaskGroupLocation, SlotProfile> applyResourceForPipeline(
            @NonNull JobMaster jobMaster, @NonNull SubPlan subPlan) {

        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> futures = new HashMap<>();
        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> preApplyResourceFutures =
                jobMaster.getPhysicalPlan().getPreApplyResourceFutures();

        // TODO If there is no enough resources for tasks, we need add some wait profile
        allocateResources(subPlan, futures, preApplyResourceFutures);
        Map<TaskGroupLocation, SlotProfile> slotProfiles = collectAssignedSlots(futures);

        // Publish partial grants before failing so pipeline cleanup can release them.
        subPlan.getJobMaster().setOwnedSlotProfiles(subPlan.getPipelineLocation(), slotProfiles);
        if (futures.size() != slotProfiles.size()) {
            throw new NoEnoughResourceException();
        }
        return slotProfiles;
    }

    /**
     * Wait for every request, including those that complete after a sibling fails. The caller needs
     * all successful assignments to roll back an incomplete allocation.
     */
    public static Map<TaskGroupLocation, SlotProfile> collectAssignedSlots(
            Map<TaskGroupLocation, CompletableFuture<SlotProfile>> futures) {
        Map<TaskGroupLocation, SlotProfile> slotProfiles = new HashMap<>();
        futures.forEach(
                (key, value) -> {
                    try {
                        SlotProfile slotProfile = value == null ? null : value.join();
                        if (slotProfile != null) {
                            slotProfiles.put(key, slotProfile);
                        }
                    } catch (CompletionException | CancellationException e) {
                        LOGGER.warning("Failed to join future for task group location: " + key, e);
                    }
                });

        return slotProfiles;
    }

    /**
     * Resolve placement from the workers that granted slots. A standalone master can schedule
     * process workers regardless of its own configuration. One process grant is sufficient to
     * identify a pipeline that uses a child JVM.
     */
    public static Map<Integer, WorkerExecutionMode> resolvePipelineExecutionModes(
            ResourceManager resourceManager, Map<TaskGroupLocation, SlotProfile> grants) {
        Map<Address, WorkerProfile> workers = resourceManager.getRegisterWorker();
        Map<Integer, WorkerExecutionMode> modes = new HashMap<>();
        grants.forEach(
                (group, slot) -> {
                    WorkerProfile worker = workers.get(slot.getWorker());
                    if (worker != null && worker.isProcessWorker()) {
                        modes.put(group.getPipelineId(), WorkerExecutionMode.PROCESS);
                    } else {
                        modes.putIfAbsent(group.getPipelineId(), WorkerExecutionMode.STANDALONE);
                    }
                });
        return modes;
    }

    private static void allocateResources(
            SubPlan subPlan,
            Map<TaskGroupLocation, CompletableFuture<SlotProfile>> futures,
            Map<TaskGroupLocation, CompletableFuture<SlotProfile>> preApplyResourceFutures) {
        subPlan.getCoordinatorVertexList()
                .forEach(
                        coordinator -> {
                            TaskGroupLocation taskGroupLocation =
                                    coordinator.getTaskGroupLocation();
                            futures.put(
                                    taskGroupLocation,
                                    preApplyResourceFutures.get(taskGroupLocation));
                        });

        subPlan.getPhysicalVertexList()
                .forEach(
                        task -> {
                            TaskGroupLocation taskGroupLocation = task.getTaskGroupLocation();
                            futures.put(
                                    taskGroupLocation,
                                    preApplyResourceFutures.get(taskGroupLocation));
                        });
    }

    /** Resolve a job's explicit request once, leaving the default and ceiling to the worker. */
    public static int requestedProcessHeapMb(JobConfig job) {
        String key = EnvCommonOptions.JOB_PROCESS_HEAP_MB.key();
        // Read flat and nested keys without allowing numeric coercion to truncate fractional MiB.
        String value =
                ReadonlyConfig.fromMap(job.getEnvOptions())
                        .get(Options.key(key).stringType().noDefaultValue());
        if (value == null) {
            return 0;
        }
        int requested;
        try {
            requested = Integer.parseInt(value);
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException(key + " must be an integer in MiB", invalid);
        }
        if (requested <= 0) {
            throw new IllegalArgumentException(key + " must be positive");
        }
        return requested;
    }

    public static CompletableFuture<SlotProfile> applyResourceForTask(
            ResourceManager resourceManager, PhysicalVertex task, Map<String, String> tags) {
        return applyResourceForTask(resourceManager, task, tags, 0);
    }

    /** The job JVM heap is shared across task groups and never added to slot resources. */
    public static CompletableFuture<SlotProfile> applyResourceForTask(
            ResourceManager resourceManager,
            PhysicalVertex task,
            Map<String, String> tags,
            int requestedHeapMb) {
        try {
            return resourceManager.applyResource(
                    task.getTaskGroupLocation().getJobId(),
                    new ResourceProfile(),
                    tags,
                    requestedHeapMb);
        } catch (NoEnoughResourceException e) {
            LOGGER.severe(
                    String.format(
                            "Job Resource not enough, jobId: %s, message: %s",
                            task.getTaskGroupLocation().getJobId(), ExceptionUtils.getMessage(e)));
            return null;
        }
    }
}
