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

package org.apache.seatunnel.engine.server.resourcemanager.group;

import org.apache.seatunnel.engine.common.config.server.WorkerGroupConfig;

import lombok.Getter;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * One change to the worker group definition.
 *
 * <p>A change names the one group or the one membership it touches, so the groups that stay as they
 * are do not have to be sent again:
 *
 * <ul>
 *   <li>{@link #setGroup} creates a group, or replaces all members of an existing one
 *   <li>{@link #deleteGroup} deletes a group
 *   <li>{@link #addWorker} adds one worker to a group
 *   <li>{@link #removeWorker} removes one worker from a group
 * </ul>
 *
 * <p>The built-in default group has no member list: every worker belongs to it until the worker is
 * removed from it. So a worker can be removed from it and added back, but the group itself cannot
 * be created, replaced or deleted.
 *
 * <p>Two changes name no group. They bring the groups back into use after the stored definition
 * could not be read, see {@link WorkerGroupManager.State}:
 *
 * <ul>
 *   <li>{@link #recover} puts the newest stored definition that can be read back in place, without
 *       placing jobs with it yet
 *   <li>{@link #resume} lets jobs be placed again, once the recovered groups have been checked
 * </ul>
 *
 * <p>A change can be {@link #basedOn based on} the version its sender read. It is then applied only
 * while the definition is still at that version. Without a version it is applied to the definition
 * as it is when the change arrives.
 */
@Getter
public final class WorkerGroupChange {

    /** What a change does. */
    public enum Type {
        SET_GROUP,
        DELETE_GROUP,
        ADD_WORKER,
        REMOVE_WORKER,
        RECOVER,
        RESUME;

        /** Whether the change touches one group, and therefore names it. */
        public boolean namesGroup() {
            return this != RECOVER && this != RESUME;
        }
    }

    private final Type type;

    /** The group the change touches, or null for a change that names no group. */
    private final String group;

    /**
     * All members of the group for {@link Type#SET_GROUP}, the one worker for {@link
     * Type#ADD_WORKER} and {@link Type#REMOVE_WORKER}, and empty for {@link Type#DELETE_GROUP}.
     */
    private final List<String> workers;

    /** The version the change is based on, or null when it does not depend on a version. */
    private final Long expectedVersion;

    /**
     * Creates a change from its parts. Use the factory methods instead, unless the parts were read
     * from a serialized change.
     *
     * @throws IllegalArgumentException if the group name is empty although the change touches a
     *     group, or the version is negative
     */
    public WorkerGroupChange(
            Type type, String group, Collection<String> workers, Long expectedVersion) {
        this.type = Objects.requireNonNull(type, "type");
        if (type.namesGroup() && (group == null || group.isEmpty())) {
            throw new IllegalArgumentException("The worker group name must not be empty.");
        }
        if (expectedVersion != null && expectedVersion < 0) {
            throw new IllegalArgumentException(
                    String.format(
                            "'%s' must not be negative, but was %d.",
                            WorkerGroupDefinition.FIELD_VERSION, expectedVersion));
        }
        this.group = group;
        this.workers =
                workers == null
                        ? Collections.emptyList()
                        : Collections.unmodifiableList(new ArrayList<>(workers));
        this.expectedVersion = expectedVersion;
    }

    /**
     * Creates the group, or replaces all members of an existing group.
     *
     * @param group name of the group
     * @param workers all members of the group after the change; empty for a group without members
     */
    public static WorkerGroupChange setGroup(String group, Collection<String> workers) {
        return new WorkerGroupChange(
                Type.SET_GROUP, group, Objects.requireNonNull(workers, "workers"), null);
    }

    /** Deletes the group. Its workers stay registered and keep their other groups. */
    public static WorkerGroupChange deleteGroup(String group) {
        return new WorkerGroupChange(Type.DELETE_GROUP, group, Collections.emptyList(), null);
    }

    /**
     * Adds one worker to the group. For the built-in default group this puts back a worker that was
     * removed from it.
     */
    public static WorkerGroupChange addWorker(String group, String worker) {
        return new WorkerGroupChange(
                Type.ADD_WORKER, group, Collections.singletonList(worker), null);
    }

    /**
     * Removes one worker from the group. For the built-in default group this keeps the worker for
     * the jobs of the groups it is a member of.
     */
    public static WorkerGroupChange removeWorker(String group, String worker) {
        return new WorkerGroupChange(
                Type.REMOVE_WORKER, group, Collections.singletonList(worker), null);
    }

    /**
     * Puts the newest stored definition that can be read back in place after the stored definition
     * could not be read. Jobs are not placed with it until {@link #resume}.
     */
    public static WorkerGroupChange recover() {
        return new WorkerGroupChange(Type.RECOVER, null, Collections.emptyList(), null);
    }

    /** Lets jobs be placed again with the groups that were recovered and checked. */
    public static WorkerGroupChange resume() {
        return new WorkerGroupChange(Type.RESUME, null, Collections.emptyList(), null);
    }

    /**
     * Returns this change bound to a version.
     *
     * @param version the version the sender read, or null to apply the change to any version
     * @throws IllegalArgumentException if the version is negative
     */
    public WorkerGroupChange basedOn(Long version) {
        return new WorkerGroupChange(type, group, workers, version);
    }

    /**
     * Applies this change to a definition. Only a change that touches a group can be applied this
     * way; the other ones need the stored documents and are carried out by {@link
     * WorkerGroupManager#update}.
     *
     * @param current the definition to change
     * @return a definition with the version of {@code current} and the membership after the change;
     *     the membership equals the one of {@code current} when the change asks for what is already
     *     there, such as adding a worker that is a member
     * @throws IllegalArgumentException if a name is malformed, or the change creates, replaces or
     *     deletes the built-in default group
     * @throws WorkerGroupNotFoundException if the group is not defined, or the worker to remove is
     *     not a member of the group
     */
    public WorkerGroupDefinition applyTo(WorkerGroupDefinition current) {
        Map<String, Collection<String>> groups = new LinkedHashMap<>(current.getGroups());
        Set<String> excludedFromDefault = new LinkedHashSet<>(current.getExcludedFromDefault());
        boolean builtIn = WorkerGroupConfig.DEFAULT_GROUP.equals(group);
        switch (type) {
            case SET_GROUP:
                rejectBuiltIn(builtIn);
                groups.put(group, workers);
                break;
            case DELETE_GROUP:
                rejectBuiltIn(builtIn);
                definedMembers(current);
                groups.remove(group);
                break;
            case ADD_WORKER:
                if (builtIn) {
                    excludedFromDefault.remove(worker());
                } else {
                    Set<String> members = new LinkedHashSet<>(definedMembers(current));
                    members.add(worker());
                    groups.put(group, members);
                }
                break;
            case REMOVE_WORKER:
                String removed = worker();
                if (builtIn) {
                    if (!excludedFromDefault.add(removed)) {
                        throw new WorkerGroupNotFoundException(
                                String.format(
                                        "Worker '%s' has already been removed from the built-in "
                                                + "worker group '%s'.",
                                        removed, group));
                    }
                } else {
                    Set<String> members = new LinkedHashSet<>(definedMembers(current));
                    if (!members.remove(removed)) {
                        throw new WorkerGroupNotFoundException(
                                String.format(
                                        "Worker '%s' is not a member of worker group '%s'.",
                                        removed, group));
                    }
                    groups.put(group, members);
                }
                break;
            default:
                throw new IllegalStateException(
                        "Not a change of one worker group or one of its workers: " + type);
        }
        return WorkerGroupDefinition.of(current.getVersion(), groups, excludedFromDefault);
    }

    private void rejectBuiltIn(boolean builtIn) {
        if (builtIn) {
            throw new IllegalArgumentException(
                    String.format(
                            "'%s' is the built-in worker group and cannot be created, replaced or "
                                    + "deleted. Every worker belongs to it until the worker is "
                                    + "removed from it.",
                            group));
        }
    }

    private Set<String> definedMembers(WorkerGroupDefinition current) {
        Set<String> members = current.getGroups().get(group);
        if (members == null) {
            throw new WorkerGroupNotFoundException(
                    String.format(
                            "Worker group '%s' is not defined. Defined worker groups: %s and the "
                                    + "built-in '%s'.",
                            group, current.getGroups().keySet(), WorkerGroupConfig.DEFAULT_GROUP));
        }
        return members;
    }

    /** The one worker of a change that adds or removes a worker, validated and trimmed. */
    private String worker() {
        if (workers.size() != 1) {
            throw new IllegalArgumentException(
                    "Exactly one worker can be added to or removed from a worker group at a time.");
        }
        return WorkerGroupDefinition.normalizeWorkerName(
                workers.get(0), "worker group '" + group + "'");
    }

    @Override
    public String toString() {
        return type
                + (type.namesGroup() ? " " + group : "")
                + (type.namesGroup() && type != Type.DELETE_GROUP ? " " + workers : "")
                + (expectedVersion == null ? "" : " based on version " + expectedVersion);
    }
}
