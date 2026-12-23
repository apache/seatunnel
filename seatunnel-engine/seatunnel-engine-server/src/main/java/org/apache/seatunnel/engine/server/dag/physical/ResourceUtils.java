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

import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.AbstractResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.NoEnoughResourceException;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.Logger;
import lombok.NonNull;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;

public class ResourceUtils {

    private static final ILogger LOGGER = Logger.getLogger(ResourceUtils.class);

    public static Map<TaskGroupLocation, SlotProfile> applyResourceForPipeline(
            @NonNull JobMaster jobMaster, @NonNull SubPlan subPlan) {

        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> futures = new HashMap<>();
        Map<TaskGroupLocation, SlotProfile> slotProfiles = new HashMap<>();
        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> preApplyResourceFutures =
                jobMaster.getPhysicalPlan().getPreApplyResourceFutures();

        // TODO If there is no enough resources for tasks, we need add some wait profile
        allocateResources(subPlan, futures, preApplyResourceFutures);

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

        // set it first, avoid can't get it when get resource not enough exception and need release
        // applied resource
        subPlan.getJobMaster().setOwnedSlotProfiles(subPlan.getPipelineLocation(), slotProfiles);

        if (futures.size() != slotProfiles.size()) {
            throw new NoEnoughResourceException();
        }
        return slotProfiles;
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

    public static CompletableFuture<SlotProfile> applyResourceForTask(
            ResourceManager resourceManager, PhysicalVertex task, Map<String, String> tags) {
        // TODO custom resource size
        try {
            return resourceManager.applyResource(
                    task.getTaskGroupLocation().getJobId(), new ResourceProfile(), tags);
        } catch (NoEnoughResourceException e) {
            LOGGER.severe(
                    String.format(
                            "Job Resource not enough, jobId: %s, message: %s",
                            task.getTaskGroupLocation().getJobId(), ExceptionUtils.getMessage(e)));
            return null;
        }
    }

    /**
     * Requests slots for a whole pipeline's task groups in one aggregate allocation.
     *
     * <p>Requesting each task group separately lets a pipeline win some slots and hand them back on
     * partial failure, so under fixed-slot contention pipelines can starve forever. One aggregate
     * request makes each pipeline either keep all of its slots or none: on failure the request
     * handler releases any partial allocation, so no slot survives a failed attempt. The request is
     * not atomic on the workers, though — individual {@code RequestSlotOperation}s can be granted
     * and then released while the handler retries — only the outcome is all-or-nothing.
     *
     * @param taskGroupLocations task groups of the pipeline, in stable index order
     * @return future completed with the granted slot profiles in task-group order, or {@code null}
     *     when the manager rejects the request synchronously (no matching worker), matching the
     *     null-future convention of {@link #applyResourceForTask}
     */
    public static CompletableFuture<List<SlotProfile>> applyResourceForSubPlan(
            @NonNull ResourceManager resourceManager,
            long jobId,
            @NonNull List<TaskGroupLocation> taskGroupLocations,
            Map<String, String> tags) {
        return applyResourceForSubPlan(resourceManager, jobId, taskGroupLocations, tags, false);
    }

    /**
     * Aggregate request variant for the declarative wait loop. {@code quietFailure} demotes the
     * expected "cannot fit yet" logging: the matcher re-evaluates a waiter on every worker-truth
     * update, so an unsuccessful attempt is normal there and only a submission-time diagnostic.
     */
    public static CompletableFuture<List<SlotProfile>> applyResourceForSubPlan(
            @NonNull ResourceManager resourceManager,
            long jobId,
            @NonNull List<TaskGroupLocation> taskGroupLocations,
            Map<String, String> tags,
            boolean quietFailure) {
        if (taskGroupLocations.isEmpty()) {
            return CompletableFuture.completedFuture(new ArrayList<>());
        }
        // TODO custom resource size — same default profile as applyResourceForTask
        List<ResourceProfile> resourceProfiles = new ArrayList<>();
        for (int i = 0; i < taskGroupLocations.size(); i++) {
            resourceProfiles.add(new ResourceProfile());
        }
        try {
            if (quietFailure && resourceManager instanceof AbstractResourceManager) {
                return ((AbstractResourceManager) resourceManager)
                        .applyResourcesQuietly(jobId, resourceProfiles, tags);
            }
            return resourceManager.applyResources(jobId, resourceProfiles, tags);
        } catch (NoEnoughResourceException e) {
            String message =
                    String.format(
                            "Pipeline resource not enough, jobId: %s, taskGroups: %s, message: %s",
                            jobId, taskGroupLocations, ExceptionUtils.getMessage(e));
            if (quietFailure) {
                LOGGER.fine(message);
            } else {
                LOGGER.severe(message);
            }
            return null;
        }
    }
}
