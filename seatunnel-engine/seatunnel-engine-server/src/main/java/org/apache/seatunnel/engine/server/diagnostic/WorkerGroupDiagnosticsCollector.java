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

package org.apache.seatunnel.engine.server.diagnostic;

import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.engine.server.resourcemanager.AbstractResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupDefinition;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupManager;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/** Builds the read-only worker group views that the REST API returns. */
@Slf4j
public final class WorkerGroupDiagnosticsCollector {

    private WorkerGroupDiagnosticsCollector() {}

    /**
     * Collects the worker groups and the registration state of their members on the master.
     *
     * @param resourceManager the master's resource manager, may be null while it is not available
     * @return a snapshot; it lists no groups when the feature is disabled or the stored definition
     *     cannot be read
     */
    public static WorkerGroupSnapshot collectWorkerGroupSnapshot(ResourceManager resourceManager) {
        WorkerGroupSnapshot snapshot = new WorkerGroupSnapshot();
        snapshot.setCollectedAt(System.currentTimeMillis());
        if (resourceManager == null) {
            return snapshot;
        }
        try {
            WorkerGroupManager workerGroupManager = resourceManager.getWorkerGroupManager();
            snapshot.setEnabled(workerGroupManager.isEnabled());
            snapshot.setAvailable(true);
            if (!workerGroupManager.isEnabled()) {
                return snapshot;
            }
            // Read once, so that the state, the version and the groups of the snapshot belong
            // together.
            WorkerGroupManager.Status status = workerGroupManager.getStatus();
            WorkerGroupDefinition definition = status.getDefinition();
            snapshot.setState(status.getState());
            snapshot.setVersion(definition.getVersion());
            snapshot.setUnreadableVersion(status.getUnreadableVersion());
            snapshot.setUnreadableDocument(status.getUnreadableDocument());
            if (status.getState() == WorkerGroupManager.State.UNREADABLE) {
                // No group is known. Listing the built-in one with every worker would look as if
                // jobs were placed on them.
                return snapshot;
            }
            Map<String, WorkerProfile> nameOwners = resolveNameOwners(resourceManager);
            snapshot.setExcludedFromDefault(new ArrayList<>(definition.getExcludedFromDefault()));

            List<String> defaultMembers = new ArrayList<>();
            nameOwners
                    .keySet()
                    .forEach(
                            name -> {
                                if (!definition.getExcludedFromDefault().contains(name)) {
                                    defaultMembers.add(name);
                                }
                            });
            // The registry has no stable order, so sort the names to keep the response stable.
            Collections.sort(defaultMembers);
            snapshot.getGroups()
                    .add(
                            buildGroup(
                                    WorkerGroupManager.DEFAULT_GROUP,
                                    true,
                                    defaultMembers,
                                    nameOwners));
            definition
                    .getGroups()
                    .forEach(
                            (group, members) ->
                                    snapshot.getGroups()
                                            .add(buildGroup(group, false, members, nameOwners)));
        } catch (Exception e) {
            snapshot.setAvailable(false);
            log.warn("Collect worker group snapshot failed: {}", ExceptionUtils.getMessage(e));
        }
        return snapshot;
    }

    /**
     * Resolves which registered worker owns each worker name.
     *
     * @param resourceManager the master's resource manager
     * @return worker name to its owner; empty when the manager does not track worker names
     */
    static Map<String, WorkerProfile> resolveNameOwners(ResourceManager resourceManager) {
        if (resourceManager instanceof AbstractResourceManager) {
            return ((AbstractResourceManager) resourceManager).getWorkerNameOwners();
        }
        return Collections.emptyMap();
    }

    private static WorkerGroupDiagnostic buildGroup(
            String name,
            boolean builtIn,
            Collection<String> memberNames,
            Map<String, WorkerProfile> nameOwners) {
        WorkerGroupDiagnostic group = new WorkerGroupDiagnostic();
        group.setName(name);
        group.setBuiltIn(builtIn);
        int registeredMembers = 0;
        int totalSlots = 0;
        int freeSlots = 0;
        for (String memberName : memberNames) {
            WorkerProfile owner = nameOwners.get(memberName);
            WorkerGroupMemberDiagnostic member = new WorkerGroupMemberDiagnostic();
            member.setName(memberName);
            member.setRegistered(owner != null);
            if (owner != null) {
                member.setAddress(String.valueOf(owner.getAddress()));
                int assigned =
                        owner.getAssignedSlots() == null ? 0 : owner.getAssignedSlots().length;
                int unassigned =
                        owner.getUnassignedSlots() == null ? 0 : owner.getUnassignedSlots().length;
                registeredMembers++;
                totalSlots += assigned + unassigned;
                freeSlots += unassigned;
            }
            group.getMembers().add(member);
        }
        group.setRegisteredMembers(registeredMembers);
        group.setTotalSlots(totalSlots);
        group.setFreeSlots(freeSlots);
        return group;
    }
}
