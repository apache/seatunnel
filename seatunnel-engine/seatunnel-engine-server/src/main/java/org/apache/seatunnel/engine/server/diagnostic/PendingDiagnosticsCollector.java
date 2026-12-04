/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.server.diagnostic;

import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.PendingJobInfo;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.AbstractResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import com.hazelcast.cluster.Address;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.stream.Collectors;

@Slf4j
public final class PendingDiagnosticsCollector {

    private static final String REASON_WAITING = "WAITING_SLOT_ASSIGNMENT";
    private static final String REASON_RESOURCE_NOT_ENOUGH = "RESOURCE_NOT_ENOUGH";
    private static final String REASON_REQUEST_FAILED = "REQUEST_FAILED";
    private static final String REASON_REQUEST_CANCELLED = "REQUEST_CANCELLED";
    private static final String REASON_NO_GROUP_MEMBER = "NO_REGISTERED_WORKER_IN_GROUP";
    private static final String REASON_NO_GROUP_MEMBER_MATCHES_TAG =
            "NO_GROUP_MEMBER_MATCHES_TAG_FILTER";
    private static final String REASON_WORKER_GROUPS_UNREADABLE = "WORKER_GROUPS_UNREADABLE";
    private static final String REASON_WORKER_GROUPS_RECOVERING = "WORKER_GROUPS_RECOVERING";

    private PendingDiagnosticsCollector() {}

    public static PendingJobDiagnostic collectJobDiagnostic(
            PendingJobInfo pendingJobInfo,
            Map<String, String> tagFilter,
            ResourceManager resourceManager) {
        if (pendingJobInfo == null) {
            return null;
        }
        JobMaster jobMaster = pendingJobInfo.getJobMaster();
        PendingJobDiagnostic diagnostic = new PendingJobDiagnostic();
        diagnostic.setJobId(jobMaster.getJobId());
        diagnostic.setJobName(jobMaster.getJobImmutableInformation().getJobName());
        diagnostic.setPendingSourceState(pendingJobInfo.getPendingSourceState());
        diagnostic.setJobStatus(jobMaster.getJobStatus());
        diagnostic.setEnqueueTimestamp(pendingJobInfo.getEnqueueTimestamp());
        diagnostic.setCheckTime(System.currentTimeMillis());
        diagnostic.setWaitDurationMs(
                diagnostic.getCheckTime() - pendingJobInfo.getEnqueueTimestamp());
        diagnostic.setTagFilter(
                tagFilter == null ? Collections.emptyMap() : new HashMap<>(tagFilter));
        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> requestFutures =
                Optional.ofNullable(jobMaster.getPhysicalPlan())
                        .map(PhysicalPlan::getPreApplyResourceFutures)
                        .map(HashMap::new)
                        .orElseGet(HashMap::new);

        buildPipelineDiagnostics(jobMaster, requestFutures, diagnostic);
        diagnostic.setTotalTaskGroups(
                diagnostic.getPipelines().stream()
                        .mapToInt(PendingPipelineDiagnostic::getTotalTaskGroups)
                        .sum());
        diagnostic.setAllocatedTaskGroups(
                diagnostic.getPipelines().stream()
                        .mapToInt(PendingPipelineDiagnostic::getAllocatedTaskGroups)
                        .sum());
        diagnostic.setLackingTaskGroups(
                diagnostic.getPipelines().stream()
                        .mapToInt(PendingPipelineDiagnostic::getLackingTaskGroups)
                        .sum());

        updateFailureReason(diagnostic);
        diagnostic.setBlockingJobIds(
                collectBlockingJobs(resourceManager, jobMaster.getJobId(), tagFilter));
        applyWorkerGroupDiagnostic(diagnostic, jobMaster, resourceManager);

        return diagnostic;
    }

    private static void buildPipelineDiagnostics(
            JobMaster jobMaster,
            Map<TaskGroupLocation, CompletableFuture<SlotProfile>> requestFutures,
            PendingJobDiagnostic diagnostic) {
        PhysicalPlan plan = jobMaster.getPhysicalPlan();
        if (plan == null) {
            diagnostic.setFailureReason(REASON_WAITING);
            diagnostic.setFailureMessage("Job master not initialized");
            return;
        }
        for (SubPlan subPlan : plan.getPipelineList()) {
            PendingPipelineDiagnostic pipelineDiagnostic = new PendingPipelineDiagnostic();
            pipelineDiagnostic.setPipelineId(subPlan.getPipelineId());
            pipelineDiagnostic.setPipelineName(subPlan.getPipelineFullName());

            List<PhysicalVertex> vertices = new ArrayList<>();
            vertices.addAll(subPlan.getCoordinatorVertexList());
            vertices.addAll(subPlan.getPhysicalVertexList());

            int allocated = 0;
            int lacking = 0;
            for (PhysicalVertex vertex : vertices) {
                TaskGroupLocation location = vertex.getTaskGroupLocation();
                PendingTaskGroupDiagnostic taskDiagnostic =
                        buildTaskDiagnostic(
                                location, vertex.getTaskFullName(), requestFutures.get(location));
                pipelineDiagnostic.getTaskGroupDiagnostics().add(taskDiagnostic);
                if (taskDiagnostic.isAllocated()) {
                    allocated++;
                } else {
                    lacking++;
                    diagnostic.getLackingTaskGroupDiagnostics().add(taskDiagnostic);
                }
            }

            pipelineDiagnostic.setTotalTaskGroups(vertices.size());
            pipelineDiagnostic.setAllocatedTaskGroups(allocated);
            pipelineDiagnostic.setLackingTaskGroups(lacking);
            diagnostic.getPipelines().add(pipelineDiagnostic);
        }
    }

    private static PendingTaskGroupDiagnostic buildTaskDiagnostic(
            TaskGroupLocation location,
            String taskFullName,
            CompletableFuture<SlotProfile> future) {
        PendingTaskGroupDiagnostic diagnostic = new PendingTaskGroupDiagnostic();
        diagnostic.setTaskGroupLocation(location);
        diagnostic.setTaskFullName(taskFullName);

        if (future == null) {
            diagnostic.setAllocated(false);
            diagnostic.setFailureReason(REASON_RESOURCE_NOT_ENOUGH);
            diagnostic.setFailureMessage("Slot request future not created");
            return diagnostic;
        }

        if (future.isCancelled()) {
            diagnostic.setAllocated(false);
            diagnostic.setFailureReason(REASON_REQUEST_CANCELLED);
            diagnostic.setFailureMessage("Slot request cancelled by resource manager");
            return diagnostic;
        }

        if (!future.isDone()) {
            diagnostic.setAllocated(false);
            diagnostic.setFailureReason(REASON_WAITING);
            diagnostic.setFailureMessage("Slot request still pending");
            return diagnostic;
        }
        try {
            SlotProfile slotProfile = future.join();
            if (slotProfile != null) {
                diagnostic.setAllocated(true);
                return diagnostic;
            }
            diagnostic.setAllocated(false);
            diagnostic.setFailureReason(REASON_RESOURCE_NOT_ENOUGH);
            diagnostic.setFailureMessage("No available slot profile");
        } catch (CompletionException e) {
            diagnostic.setAllocated(false);
            diagnostic.setFailureReason(REASON_REQUEST_FAILED);
            diagnostic.setFailureMessage(ExceptionUtils.getMessage(e));
        }
        return diagnostic;
    }

    private static void updateFailureReason(PendingJobDiagnostic diagnostic) {
        if (diagnostic.getLackingTaskGroupDiagnostics().isEmpty()) {
            if (diagnostic.getFailureReason() == null) {
                diagnostic.setFailureReason(REASON_WAITING);
                diagnostic.setFailureMessage("Job is waiting for scheduler to retry");
            }
            return;
        }

        Map<String, Long> reasonCounter =
                diagnostic.getLackingTaskGroupDiagnostics().stream()
                        .collect(
                                Collectors.groupingBy(
                                        PendingTaskGroupDiagnostic::getFailureReason,
                                        Collectors.counting()));
        String dominantReason =
                reasonCounter.entrySet().stream()
                        .max(Map.Entry.comparingByValue())
                        .map(Map.Entry::getKey)
                        .orElse(REASON_RESOURCE_NOT_ENOUGH);
        diagnostic.setFailureReason(dominantReason);
        diagnostic.setFailureMessage(
                diagnostic.getLackingTaskGroupDiagnostics().stream()
                        .filter(diag -> dominantReason.equals(diag.getFailureReason()))
                        .map(PendingTaskGroupDiagnostic::getFailureMessage)
                        .filter(message -> message != null && !message.isEmpty())
                        .distinct()
                        .collect(Collectors.joining("; ")));
    }

    private static List<Long> collectBlockingJobs(
            ResourceManager resourceManager, long jobId, Map<String, String> tagFilter) {
        if (resourceManager == null) {
            return Collections.emptyList();
        }
        Map<String, String> tags =
                tagFilter == null ? Collections.emptyMap() : new HashMap<>(tagFilter);
        List<SlotProfile> assignedSlots = Collections.emptyList();
        try {
            assignedSlots = resourceManager.getAssignedSlots(tags);
        } catch (Exception e) {
            log.warn("Collect assigned slots failed: {}", ExceptionUtils.getMessage(e));
        }
        Set<Long> blocking = new HashSet<>();
        for (SlotProfile slotProfile : assignedSlots) {
            long ownerId = slotProfile.getOwnerJobID();
            if (ownerId > 0 && ownerId != jobId) {
                blocking.add(ownerId);
            }
        }
        return new ArrayList<>(blocking);
    }

    public static PendingClusterSnapshot collectClusterSnapshot(
            ResourceManager resourceManager, Map<String, String> tagFilter) {
        PendingClusterSnapshot snapshot = new PendingClusterSnapshot();
        if (resourceManager == null) {
            return snapshot;
        }
        Map<String, String> tags =
                tagFilter == null ? Collections.emptyMap() : new HashMap<>(tagFilter);
        List<SlotProfile> assignedSlots = Collections.emptyList();
        List<SlotProfile> unassignedSlots = Collections.emptyList();
        try {
            assignedSlots = resourceManager.getAssignedSlots(tags);
            unassignedSlots = resourceManager.getUnassignedSlots(tags);
        } catch (Exception e) {
            log.warn("Collect slots info failed: {}", ExceptionUtils.getMessage(e));
        }
        snapshot.setAssignedSlots(assignedSlots.size());
        snapshot.setFreeSlots(unassignedSlots.size());
        snapshot.setTotalSlots(assignedSlots.size() + unassignedSlots.size());
        try {
            snapshot.setWorkerCount(resourceManager.workerCount(tags));
        } catch (Exception e) {
            log.warn("Collect worker count failed: {}", ExceptionUtils.getMessage(e));
        }
        snapshot.setWorkers(collectWorkerResourceSnapshot(resourceManager).getWorkers());
        return snapshot;
    }

    /** Collects a point-in-time projection of the resources registered by the master. */
    public static WorkerResourceSnapshot collectWorkerResourceSnapshot(
            ResourceManager resourceManager) {
        WorkerResourceSnapshot snapshot = new WorkerResourceSnapshot();
        snapshot.setCollectedAt(System.currentTimeMillis());
        if (resourceManager == null) {
            return snapshot;
        }
        try {
            Map<Address, WorkerProfile> registerWorker = resourceManager.getRegisterWorker();
            if (registerWorker == null) {
                return snapshot;
            }
            WorkerGroupManager workerGroupManager = enabledWorkerGroupManager(resourceManager);
            Map<String, WorkerProfile> nameOwners =
                    workerGroupManager == null
                            ? Collections.emptyMap()
                            : WorkerGroupDiagnosticsCollector.resolveNameOwners(resourceManager);
            List<WorkerResourceDiagnostic> workers =
                    registerWorker.entrySet().stream()
                            .map(
                                    entry -> {
                                        WorkerResourceDiagnostic worker =
                                                convertWorker(entry.getKey(), entry.getValue());
                                        if (worker != null && workerGroupManager != null) {
                                            setWorkerGroups(
                                                    worker,
                                                    entry.getValue(),
                                                    workerGroupManager,
                                                    nameOwners);
                                        }
                                        return worker;
                                    })
                            .filter(worker -> worker != null)
                            .sorted(Comparator.comparing(WorkerResourceDiagnostic::getAddress))
                            .collect(Collectors.toList());
            snapshot.setAvailable(true);
            snapshot.setWorkers(workers);
        } catch (Exception e) {
            log.warn("Collect worker resource snapshot failed: {}", ExceptionUtils.getMessage(e));
        }
        return snapshot;
    }

    /**
     * Returns the worker group manager when worker groups affect scheduling, otherwise null. Group
     * details are only reported while the feature is enabled, so that responses stay unchanged for
     * clusters that do not use it.
     */
    private static WorkerGroupManager enabledWorkerGroupManager(ResourceManager resourceManager) {
        if (resourceManager == null) {
            return null;
        }
        WorkerGroupManager workerGroupManager = resourceManager.getWorkerGroupManager();
        return workerGroupManager != null && workerGroupManager.isEnabled()
                ? workerGroupManager
                : null;
    }

    private static void setWorkerGroups(
            WorkerResourceDiagnostic diagnostic,
            WorkerProfile workerProfile,
            WorkerGroupManager workerGroupManager,
            Map<String, WorkerProfile> nameOwners) {
        String workerName = WorkerGroupManager.workerName(workerProfile);
        diagnostic.setWorkerName(workerName);
        WorkerProfile owner = nameOwners.get(workerName);
        boolean ownsName =
                owner != null
                        && owner.getAddress() != null
                        && owner.getAddress().equals(workerProfile.getAddress());
        diagnostic.setWorkerGroups(
                ownsName ? workerGroupManager.groupsOf(workerName) : Collections.emptyList());
    }

    /**
     * Explains why a job that lacks slots cannot be placed in its worker group right now, and
     * narrows the blocking jobs to the ones that hold slots on the job's candidate workers.
     */
    private static void applyWorkerGroupDiagnostic(
            PendingJobDiagnostic diagnostic, JobMaster jobMaster, ResourceManager resourceManager) {
        WorkerGroupManager workerGroupManager = enabledWorkerGroupManager(resourceManager);
        if (workerGroupManager == null) {
            return;
        }
        String workerGroup = jobMaster.getWorkerGroup();
        diagnostic.setWorkerGroup(workerGroup);
        if (!(resourceManager instanceof AbstractResourceManager)) {
            return;
        }
        AbstractResourceManager manager = (AbstractResourceManager) resourceManager;
        Map<String, String> jobTagFilter = jobTagFilter(jobMaster);
        Collection<WorkerProfile> groupMembers =
                manager.filterWorkerByGroupAndTag(workerGroup, null);
        Collection<WorkerProfile> candidates =
                manager.filterWorkerByGroupAndTag(workerGroup, jobTagFilter);

        if (diagnostic.getLackingTaskGroups() > 0) {
            WorkerGroupManager.Status status = workerGroupManager.getStatus();
            if (status.getState() != WorkerGroupManager.State.READY) {
                // No job is placed at all, whatever its group and however many members it has.
                diagnostic.setFailureReason(
                        status.getState() == WorkerGroupManager.State.UNREADABLE
                                ? REASON_WORKER_GROUPS_UNREADABLE
                                : REASON_WORKER_GROUPS_RECOVERING);
                diagnostic.setFailureMessage(status.getPlacementHoldReason());
            } else if (groupMembers.isEmpty()) {
                diagnostic.setFailureReason(REASON_NO_GROUP_MEMBER);
                diagnostic.setFailureMessage(
                        String.format(
                                "No registered worker is a member of worker group '%s'",
                                workerGroup));
            } else if (candidates.isEmpty()) {
                diagnostic.setFailureReason(REASON_NO_GROUP_MEMBER_MATCHES_TAG);
                diagnostic.setFailureMessage(
                        String.format(
                                "Worker group '%s' has %d registered member(s), but none matches tag filter %s",
                                workerGroup, groupMembers.size(), jobTagFilter));
            }
        }

        Set<Long> blocking = new HashSet<>();
        for (WorkerProfile candidate : candidates) {
            if (candidate.getAssignedSlots() == null) {
                continue;
            }
            for (SlotProfile slotProfile : candidate.getAssignedSlots()) {
                if (slotProfile == null) {
                    continue;
                }
                long ownerId = slotProfile.getOwnerJobID();
                if (ownerId > 0 && ownerId != jobMaster.getJobId()) {
                    blocking.add(ownerId);
                }
            }
        }
        diagnostic.setBlockingJobIds(new ArrayList<>(blocking));
    }

    /** Returns the tag filter of the job, which every pipeline of a job shares. */
    private static Map<String, String> jobTagFilter(JobMaster jobMaster) {
        PhysicalPlan plan = jobMaster.getPhysicalPlan();
        if (plan == null || plan.getPipelineList().isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, String> tags = plan.getPipelineList().get(0).getTags();
        return tags == null ? Collections.emptyMap() : tags;
    }

    private static WorkerResourceDiagnostic convertWorker(
            Address registeredAddress, WorkerProfile workerProfile) {
        if (workerProfile == null) {
            return null;
        }
        WorkerResourceDiagnostic diagnostic = new WorkerResourceDiagnostic();
        Address address = workerProfile.getAddress();
        if (address == null) {
            address = registeredAddress;
        }
        diagnostic.setAddress(address == null ? "UNKNOWN" : address.toString());
        if (workerProfile.getAttributes() != null) {
            diagnostic.setTags(new HashMap<>(workerProfile.getAttributes()));
        } else {
            diagnostic.setTags(Collections.emptyMap());
        }
        diagnostic.setDynamicSlot(workerProfile.isDynamicSlot());
        int assignedSlots =
                workerProfile.getAssignedSlots() == null
                        ? 0
                        : workerProfile.getAssignedSlots().length;
        int unassignedSlots =
                workerProfile.getUnassignedSlots() == null
                        ? 0
                        : workerProfile.getUnassignedSlots().length;
        diagnostic.setUsedSlots(assignedSlots);
        diagnostic.setTotalSlots(assignedSlots + unassignedSlots);
        diagnostic.setFreeSlots(unassignedSlots);
        setResourceValues(diagnostic, workerProfile.getProfile(), true);
        setResourceValues(diagnostic, workerProfile.getUnassignedResource(), false);
        SystemLoadInfo systemLoadInfo = workerProfile.getSystemLoadInfo();
        if (systemLoadInfo != null) {
            diagnostic.setCpuUsage(systemLoadInfo.getCpuPercentage());
            diagnostic.setMemUsage(systemLoadInfo.getMemPercentage());
        }
        List<Long> runningJobs =
                workerProfile.getAssignedSlots() == null
                        ? Collections.emptyList()
                        : Arrays.stream(workerProfile.getAssignedSlots())
                                .filter(slot -> slot != null && slot.getOwnerJobID() > 0)
                                .map(SlotProfile::getOwnerJobID)
                                .distinct()
                                .sorted()
                                .collect(Collectors.toList());
        diagnostic.setRunningJobIds(runningJobs);
        return diagnostic;
    }

    private static void setResourceValues(
            WorkerResourceDiagnostic diagnostic, ResourceProfile resource, boolean total) {
        if (resource == null) {
            return;
        }
        if (total) {
            diagnostic.setTotalCpuCores(
                    resource.getCpu() == null ? null : resource.getCpu().getCore());
            diagnostic.setTotalHeapMemoryBytes(
                    resource.getHeapMemory() == null ? null : resource.getHeapMemory().getBytes());
        } else {
            diagnostic.setAvailableCpuCores(
                    resource.getCpu() == null ? null : resource.getCpu().getCore());
            diagnostic.setAvailableHeapMemoryBytes(
                    resource.getHeapMemory() == null ? null : resource.getHeapMemory().getBytes());
        }
    }
}
