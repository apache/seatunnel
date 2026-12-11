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

import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions;
import org.apache.seatunnel.engine.common.config.server.WorkerGroupConfig;
import org.apache.seatunnel.engine.common.exception.JobException;
import org.apache.seatunnel.engine.server.common.statestore.workergroup.WorkerGroupStateStore;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.rest.RestConstant;

import com.hazelcast.cluster.Address;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;

/**
 * Decides which registered workers a job may use, based on the worker group named by the job.
 *
 * <p>A group only narrows the candidate workers of a slot request. It never counts slots: a slot is
 * still granted by the worker that owns it, so a worker shared by several groups cannot hand out
 * the same slot twice.
 *
 * <p>Membership is owned by the master. The groups are not configured in a file: they are changed
 * through {@link #update} and kept in the cluster state, from which a master that takes over reads
 * them with {@link #load()}. Readers always see one complete {@link WorkerGroupDefinition}.
 *
 * <p>If the stored definition cannot be read, the manager does not guess one. It places no job
 * until an administrator has recovered the groups and resumed placement, see {@link State}.
 */
@Slf4j
public class WorkerGroupManager {

    /** The built-in group used by jobs that do not name a group. */
    public static final String DEFAULT_GROUP = WorkerGroupConfig.DEFAULT_GROUP;

    /** A manager for resource managers that do not support worker groups. */
    public static final WorkerGroupManager DISABLED = new WorkerGroupManager(false, () -> null);

    private static final DefinitionHold NO_HOLD = () -> {};

    /**
     * How far the stored definition can be used.
     *
     * <p>The definition says which workers are kept for which jobs. A master that cannot read it
     * does not know that any more, and treating it as empty would open every worker to every job.
     * So it stops placing jobs instead, and an administrator brings the groups back in two steps:
     * {@link WorkerGroupChange#recover} puts the newest stored definition that can be read back in
     * place, and {@link WorkerGroupChange#resume} lets jobs be placed with it. In between, the
     * administrator repeats the changes that the recovered definition lacks. Placement does not
     * start again on its own, because a worker that the lost change had taken out of a group would
     * otherwise be used again before anybody looked.
     */
    public enum State {
        /** The definition was read and jobs are placed with it. */
        READY,

        /**
         * The newest stored document cannot be read. No job is placed, in any group, and the groups
         * cannot be changed. Running jobs are not touched and nothing stored is removed.
         */
        UNREADABLE,

        /**
         * A stored definition that can be read was put back in place. It can be changed like any
         * other, but still no job is placed: a job that is submitted waits, or is rejected on a
         * cluster where jobs do not wait for slots. The state is part of the stored definition, so
         * a master that takes over stays in it.
         */
        RECOVERING
    }

    /**
     * The definition together with how far it can be used. An instance never changes, so a reader
     * that takes one sees a state and groups that belong together.
     */
    @Getter
    public static final class Status {

        private static final Status NOTHING_DEFINED =
                new Status(State.READY, WorkerGroupDefinition.EMPTY, null, null);

        private final State state;

        /**
         * The definition in effect. While {@link State#UNREADABLE} it defines nothing and carries
         * the version of the document that cannot be read.
         */
        private final WorkerGroupDefinition definition;

        /**
         * Version of the stored document that cannot be read, or null when there is none. It is
         * kept while {@link State#RECOVERING}, so that an administrator can see what was lost.
         */
        private final Long unreadableVersion;

        /** The stored document that cannot be read, as it is stored, or null when there is none. */
        private final String unreadableDocument;

        private Status(
                State state,
                WorkerGroupDefinition definition,
                Long unreadableVersion,
                String unreadableDocument) {
            this.state = state;
            this.definition = definition;
            this.unreadableVersion = unreadableVersion;
            this.unreadableDocument = unreadableDocument;
        }

        /**
         * Tells why no job is placed with the worker groups.
         *
         * @return what an administrator has to do before jobs are placed again, or null when jobs
         *     are placed
         */
        public String getPlacementHoldReason() {
            switch (state) {
                case UNREADABLE:
                    return String.format(
                            "The stored worker group definition, version %d, cannot be read, so "
                                    + "no job is placed until an administrator recovers the worker "
                                    + "groups with POST %s and resumes placement with POST %s.",
                            unreadableVersion,
                            RestConstant.REST_URL_RECOVER_WORKER_GROUPS,
                            RestConstant.REST_URL_RESUME_WORKER_GROUPS);
                case RECOVERING:
                    return String.format(
                            "The worker groups are being recovered at version %d, so no job is "
                                    + "placed until an administrator resumes placement with POST "
                                    + "%s.",
                            definition.getVersion(), RestConstant.REST_URL_RESUME_WORKER_GROUPS);
                default:
                    return null;
            }
        }
    }

    private final boolean enabled;

    private final Supplier<WorkerGroupStateStore> storeSupplier;

    /**
     * Orders updates against job submissions. It is fair, so that a steady stream of submissions
     * cannot keep an update waiting forever.
     */
    private final ReentrantReadWriteLock definitionLock = new ReentrantReadWriteLock(true);

    private volatile Status status = Status.NOTHING_DEFINED;

    /**
     * Creates a manager. Nothing is read until {@link #load()} is called.
     *
     * @param enabled whether worker groups affect scheduling on this cluster
     * @param storeSupplier supplies the store of the definition; only used while enabled, and not
     *     before the first load or update
     */
    public WorkerGroupManager(boolean enabled, Supplier<WorkerGroupStateStore> storeSupplier) {
        this.enabled = enabled;
        this.storeSupplier = storeSupplier;
    }

    /**
     * Reads the stored definition. It is called when this node becomes the active master, before
     * any job is scheduled, so that the new master continues with the groups the previous master
     * wrote. Nothing is stored on a cluster that never defined a group, and the definition is then
     * empty: every registered worker belongs to the built-in default group.
     *
     * <p>If the newest stored document cannot be read, the manager is {@link State#UNREADABLE}
     * afterwards. Nothing stored is changed by this method.
     */
    public void load() {
        if (!enabled) {
            return;
        }
        Status loaded = read(storeSupplier.get().readAll());
        definitionLock.writeLock().lock();
        try {
            status = loaded;
        } finally {
            definitionLock.writeLock().unlock();
        }
        WorkerGroupDefinition definition = loaded.getDefinition();
        switch (loaded.getState()) {
            case UNREADABLE:
                // Already reported by read(), together with why the document cannot be read.
                break;
            case RECOVERING:
                log.warn(
                        "Worker groups are enabled and are being recovered at version {}: groups "
                                + "{}, workers excluded from '{}': {}. {}",
                        definition.getVersion(),
                        definition.getGroups(),
                        DEFAULT_GROUP,
                        definition.getExcludedFromDefault(),
                        loaded.getPlacementHoldReason());
                break;
            default:
                log.info(
                        "Worker groups are enabled, definition version {}: groups {}, workers "
                                + "excluded from '{}': {}",
                        definition.getVersion(),
                        definition.getGroups(),
                        DEFAULT_GROUP,
                        definition.getExcludedFromDefault());
        }
    }

    /**
     * Decides from the stored documents what this master works with. Only the document with the
     * highest version counts: an older one is not used in its place, because it may let a worker be
     * used that the newest one keeps out.
     */
    private static Status read(NavigableMap<Long, String> stored) {
        Map.Entry<Long, String> newest = stored.lastEntry();
        if (newest == null) {
            return Status.NOTHING_DEFINED;
        }
        WorkerGroupDefinition definition;
        try {
            definition = readStored(newest.getKey(), newest.getValue());
        } catch (IllegalArgumentException e) {
            Status unreadable =
                    new Status(
                            State.UNREADABLE,
                            WorkerGroupDefinition.EMPTY.withVersion(newest.getKey()),
                            newest.getKey(),
                            newest.getValue());
            log.error(
                    "{} Running jobs are not touched and the stored versions {} are kept. Stored "
                            + "document: {}",
                    unreadable.getPlacementHoldReason(),
                    stored.keySet(),
                    newest.getValue(),
                    e);
            return unreadable;
        }
        if (!definition.isRecovering()) {
            return new Status(State.READY, definition, null, null);
        }
        // The document that could not be read is kept until placement is resumed.
        for (Map.Entry<Long, String> older :
                stored.headMap(newest.getKey(), false).descendingMap().entrySet()) {
            try {
                readStored(older.getKey(), older.getValue());
            } catch (IllegalArgumentException e) {
                return new Status(State.RECOVERING, definition, older.getKey(), older.getValue());
            }
        }
        return new Status(State.RECOVERING, definition, null, null);
    }

    /**
     * Reads one stored document.
     *
     * @param version the version the document is stored under
     * @param document the stored document
     * @return the definition of that version
     * @throws IllegalArgumentException if the document does not describe a valid definition, or
     *     describes another version than the one it is stored under
     */
    private static WorkerGroupDefinition readStored(long version, String document) {
        WorkerGroupDefinition definition = WorkerGroupDefinition.fromJson(document);
        if (definition.getVersion() != version) {
            throw new IllegalArgumentException(
                    String.format(
                            "The document that is stored as version %d describes version %d.",
                            version, definition.getVersion()));
        }
        return definition;
    }

    /**
     * Applies one change to the definition: it creates, replaces or deletes one group, or adds one
     * worker to a group or removes it. The same method recovers a definition that could not be read
     * and resumes placement, see {@link State}.
     *
     * <p>Changes are applied one after another, so two administrators who change different groups
     * or workers at the same time both succeed. A change that is {@link WorkerGroupChange#basedOn
     * based on a version} is applied only while the definition is still at that version. Running
     * jobs are not touched: the new definition is used by slot requests made after this method
     * returns. A group that jobs still use cannot be deleted, because those jobs could never be
     * placed again.
     *
     * <p>A change never lowers the version, and none removes the stored document it replaces: only
     * the documents before that one are removed, and none at all while the groups are recovered.
     *
     * @param change the change to apply
     * @param jobsByGroup supplies the ids of the running and pending jobs of each group; only
     *     consulted when the change deletes a group
     * @return the definition that is in effect after the call; the current one, unchanged, when the
     *     change asks for what is already there
     * @throws IllegalArgumentException if worker groups are disabled or the change is malformed
     * @throws WorkerGroupNotFoundException if the group is not defined, or the worker to remove is
     *     not a member of the group
     * @throws WorkerGroupConflictException if the change is based on another version, deletes a
     *     group that jobs still use, or does not fit the {@link State} the manager is in
     */
    public WorkerGroupDefinition update(
            WorkerGroupChange change,
            Supplier<Map<String, ? extends Collection<Long>>> jobsByGroup) {
        if (!enabled) {
            throw new IllegalArgumentException(
                    String.format(
                            "Worker groups are not enabled on this cluster. Set `%s.%s: true` in "
                                    + "seatunnel.yaml of the master nodes.",
                            ServerConfigOptions.MasterServerConfigOptions.WORKER_GROUP.key(),
                            ServerConfigOptions.MasterServerConfigOptions.WORKER_GROUP_ENABLED
                                    .key()));
        }
        definitionLock.writeLock().lock();
        try {
            Status current = status;
            switch (change.getType()) {
                case RECOVER:
                    return recover(current, change);
                case RESUME:
                    return resume(current, change);
                default:
                    return changeMembership(current, change, jobsByGroup);
            }
        } finally {
            definitionLock.writeLock().unlock();
        }
    }

    /** Changes one group or one of its workers. Called with the definition lock held. */
    private WorkerGroupDefinition changeMembership(
            Status currentStatus,
            WorkerGroupChange change,
            Supplier<Map<String, ? extends Collection<Long>>> jobsByGroup) {
        if (currentStatus.getState() == State.UNREADABLE) {
            throw new WorkerGroupConflictException(
                    String.format(
                            "The stored worker group definition, version %d, cannot be read, so "
                                    + "the worker groups cannot be changed. Recover them first "
                                    + "with POST %s.",
                            currentStatus.getUnreadableVersion(),
                            RestConstant.REST_URL_RECOVER_WORKER_GROUPS));
        }
        WorkerGroupDefinition current = currentStatus.getDefinition();
        checkBasedOnCurrentVersion(change, current);
        WorkerGroupDefinition requested = change.applyTo(current);
        if (current.hasSameMembership(requested)) {
            return current;
        }
        Set<String> deletedGroups = new LinkedHashSet<>(current.getGroups().keySet());
        deletedGroups.removeAll(requested.getGroups().keySet());
        if (!deletedGroups.isEmpty()) {
            Map<String, ? extends Collection<Long>> usedGroups = jobsByGroup.get();
            for (String deletedGroup : deletedGroups) {
                Collection<Long> jobIds = usedGroups.get(deletedGroup);
                if (jobIds != null && !jobIds.isEmpty()) {
                    throw new WorkerGroupConflictException(
                            String.format(
                                    "Worker group '%s' is used by running or pending jobs %s "
                                            + "and cannot be deleted. Stop these jobs first.",
                                    deletedGroup, jobIds));
                }
            }
        }
        boolean recovering = currentStatus.getState() == State.RECOVERING;
        WorkerGroupDefinition next =
                requested.withVersion(current.getVersion() + 1).withRecovering(recovering);
        // Store first: if the write fails, this master keeps scheduling with the definition
        // that a master taking over would also read.
        WorkerGroupStateStore store = storeSupplier.get();
        store.write(next.getVersion(), next.toJson());
        if (recovering) {
            // Nothing is removed: the document that could not be read stays until placement is
            // resumed, so that it can be compared with the groups that are being put back.
            status =
                    new Status(
                            State.RECOVERING,
                            next,
                            currentStatus.getUnreadableVersion(),
                            currentStatus.getUnreadableDocument());
        } else {
            status = new Status(State.READY, next, null, null);
            // The version before is kept, so that the definition falls back by one change, and
            // not to nothing, if the newest document does not reach the external storage.
            store.removeVersionsBelow(next.getVersion() - 1);
        }
        log.info(
                "Worker group definition changed from version {} to {} by [{}]: groups {} -> "
                        + "{}, workers excluded from '{}': {} -> {}",
                current.getVersion(),
                next.getVersion(),
                change,
                current.getGroups(),
                next.getGroups(),
                DEFAULT_GROUP,
                current.getExcludedFromDefault(),
                next.getExcludedFromDefault());
        return next;
    }

    /**
     * Puts the newest stored definition that can be read back in place, as a new version that is
     * marked as recovering. If no stored version can be read, the new version defines nothing. Jobs
     * are not placed with it, whatever it contains, until {@link #resume}. Called with the
     * definition lock held.
     */
    private WorkerGroupDefinition recover(Status currentStatus, WorkerGroupChange change) {
        if (currentStatus.getState() == State.READY) {
            throw new WorkerGroupConflictException(
                    "The stored worker group definition can be read, so there is nothing to "
                            + "recover.");
        }
        if (currentStatus.getState() == State.RECOVERING) {
            throw new WorkerGroupConflictException(
                    String.format(
                            "The worker groups are already being recovered at version %d. Check "
                                    + "them, repeat the changes that are missing and resume "
                                    + "placement with POST %s.",
                            currentStatus.getDefinition().getVersion(),
                            RestConstant.REST_URL_RESUME_WORKER_GROUPS));
        }
        checkBasedOnCurrentVersion(change, currentStatus.getDefinition());
        long unreadableVersion = currentStatus.getUnreadableVersion();
        WorkerGroupStateStore store = storeSupplier.get();
        NavigableMap<Long, String> stored = store.readAll();
        WorkerGroupDefinition readable = null;
        for (Map.Entry<Long, String> older :
                stored.headMap(unreadableVersion, false).descendingMap().entrySet()) {
            try {
                readable = readStored(older.getKey(), older.getValue());
                break;
            } catch (IllegalArgumentException e) {
                log.warn(
                        "Worker group definition version {} cannot be read either and is skipped: "
                                + "{}",
                        older.getKey(),
                        e.getMessage());
            }
        }
        // Above every stored version, so that the version never goes down and no stored document
        // is replaced.
        long nextVersion =
                Math.max(unreadableVersion, stored.isEmpty() ? 0L : stored.lastKey()) + 1;
        WorkerGroupDefinition next =
                (readable == null ? WorkerGroupDefinition.EMPTY : readable)
                        .withVersion(nextVersion)
                        .withRecovering(true);
        store.write(next.getVersion(), next.toJson());
        status =
                new Status(
                        State.RECOVERING,
                        next,
                        unreadableVersion,
                        currentStatus.getUnreadableDocument());
        log.warn(
                "Worker group definition version {} cannot be read and was recovered as version "
                        + "{} from {}: groups {}, workers excluded from '{}': {}. No job is placed "
                        + "until placement is resumed.",
                unreadableVersion,
                next.getVersion(),
                readable == null
                        ? "nothing, because no stored version can be read"
                        : "version " + readable.getVersion(),
                next.getGroups(),
                DEFAULT_GROUP,
                next.getExcludedFromDefault());
        return next;
    }

    /**
     * Lets jobs be placed with the recovered groups. The definition is stored once more, without
     * the recovering mark, and the documents it replaces are removed, the one that could not be
     * read included. Called with the definition lock held.
     */
    private WorkerGroupDefinition resume(Status currentStatus, WorkerGroupChange change) {
        if (currentStatus.getState() == State.UNREADABLE) {
            throw new WorkerGroupConflictException(
                    String.format(
                            "The stored worker group definition, version %d, cannot be read. "
                                    + "Recover the worker groups first with POST %s.",
                            currentStatus.getUnreadableVersion(),
                            RestConstant.REST_URL_RECOVER_WORKER_GROUPS));
        }
        if (currentStatus.getState() == State.READY) {
            throw new WorkerGroupConflictException(
                    "Jobs are placed with the worker groups already, so there is nothing to "
                            + "resume.");
        }
        WorkerGroupDefinition current = currentStatus.getDefinition();
        checkBasedOnCurrentVersion(change, current);
        WorkerGroupDefinition next =
                current.withVersion(current.getVersion() + 1).withRecovering(false);
        WorkerGroupStateStore store = storeSupplier.get();
        store.write(next.getVersion(), next.toJson());
        status = new Status(State.READY, next, null, null);
        store.removeVersionsBelow(next.getVersion() - 1);
        log.info(
                "Placement with the worker groups was resumed at version {}: groups {}, workers "
                        + "excluded from '{}': {}",
                next.getVersion(),
                next.getGroups(),
                DEFAULT_GROUP,
                next.getExcludedFromDefault());
        return next;
    }

    private static void checkBasedOnCurrentVersion(
            WorkerGroupChange change, WorkerGroupDefinition current) {
        Long expectedVersion = change.getExpectedVersion();
        if (expectedVersion != null && expectedVersion != current.getVersion()) {
            throw new WorkerGroupConflictException(
                    String.format(
                            "The worker group definition is at version %d, but the request is "
                                    + "based on version %d. Read the definition again and "
                                    + "repeat the change.",
                            current.getVersion(), expectedVersion));
        }
    }

    /**
     * Keeps the definition from changing until the returned hold is closed.
     *
     * <p>A job submission holds the definition from the moment it checks that its group exists
     * until the job is registered. A change that deletes the group therefore runs either before the
     * check, and the submission is rejected, or after the registration, and the deletion is
     * rejected. Changes wait meanwhile; submissions do not block each other.
     *
     * @return a hold to close in a finally block or with try-with-resources; it does nothing when
     *     worker groups are disabled
     */
    public DefinitionHold holdDefinition() {
        if (!enabled) {
            return NO_HOLD;
        }
        definitionLock.readLock().lock();
        return definitionLock.readLock()::unlock;
    }

    /** Releases a hold taken with {@link #holdDefinition()}. */
    public interface DefinitionHold extends AutoCloseable {
        @Override
        void close();
    }

    /**
     * Tells whether worker groups affect scheduling. When this returns false, callers must behave
     * exactly as if the feature did not exist.
     */
    public boolean isEnabled() {
        return enabled;
    }

    /** Returns the definition together with how far it can be used, read at one moment. */
    public Status getStatus() {
        return status;
    }

    /** Returns how far the stored definition can be used. */
    public State getState() {
        return status.getState();
    }

    /**
     * Returns the definition that is in effect now. While the manager is {@link State#UNREADABLE}
     * it defines nothing.
     */
    public WorkerGroupDefinition getDefinition() {
        return status.getDefinition();
    }

    /**
     * Returns the defined groups and their member names. The built-in default group is not part of
     * the result because its members are every registered worker that is not excluded.
     *
     * @return an unmodifiable view in the order the groups were defined
     */
    public Map<String, Set<String>> getGroups() {
        return status.getDefinition().getGroups();
    }

    /** Returns the names of the workers that are kept out of the built-in default group. */
    public Set<String> getExcludedFromDefault() {
        return status.getDefinition().getExcludedFromDefault();
    }

    /**
     * Reads the worker group of a job from its {@code env} options.
     *
     * @param envOptions the job's env options, may be null
     * @return the named group, or the built-in default group when the option is absent or blank
     */
    public static String resolveJobWorkerGroup(Map<String, Object> envOptions) {
        Object value =
                envOptions == null ? null : envOptions.get(EnvCommonOptions.WORKER_GROUP.key());
        return normalize(value == null ? null : String.valueOf(value));
    }

    /** Maps a missing or blank group name to the built-in default group. */
    public static String normalize(String workerGroup) {
        return workerGroup == null || workerGroup.trim().isEmpty()
                ? DEFAULT_GROUP
                : workerGroup.trim();
    }

    /**
     * Validates the worker group of a job at submission.
     *
     * <p>Rejecting early keeps a job with a misspelled group from waiting forever, and keeps a job
     * that asks for a group from silently running anywhere when the feature is disabled.
     *
     * <p>While no job is placed, see {@link State}, a job of the built-in default group is treated
     * like any other: until the groups are back in use it is not known which workers are kept out
     * of that group. Such a job is rejected, with one exception: while the groups are {@link
     * State#RECOVERING} and jobs wait for slots on this cluster, the job is accepted and waits
     * until placement is resumed. Its group is checked against the recovered groups. A job cannot
     * wait while the definition is {@link State#UNREADABLE}, because its group cannot be checked
     * then, and a rejected submission is what makes the problem visible before anybody has acted.
     *
     * @param envOptions the job's env options, may be null
     * @param jobsWaitForSlots whether a job that gets no slot waits for one on this cluster, as it
     *     does with the WAIT schedule strategy, instead of failing
     * @throws JobException if the job names a group while the feature is disabled, names a group
     *     that is not defined, or is submitted while no job is placed and it cannot wait
     */
    public void checkJobWorkerGroup(Map<String, Object> envOptions, boolean jobsWaitForSlots) {
        // Read once, so that the state and the groups the job is checked against belong together.
        Status current = status;
        String holdReason = current.getPlacementHoldReason();
        if (holdReason != null && !(jobsWaitForSlots && current.getState() == State.RECOVERING)) {
            throw new JobException(holdReason + " Submit the job again after that.");
        }
        String workerGroup = resolveJobWorkerGroup(envOptions);
        if (DEFAULT_GROUP.equals(workerGroup)) {
            return;
        }
        if (!enabled) {
            throw new JobException(
                    String.format(
                            "The job sets `%s = \"%s\"`, but worker groups are not enabled on this "
                                    + "cluster. Set `%s.%s: true` in seatunnel.yaml of the master "
                                    + "nodes, or remove the option from the job.",
                            EnvCommonOptions.WORKER_GROUP.key(),
                            workerGroup,
                            ServerConfigOptions.MasterServerConfigOptions.WORKER_GROUP.key(),
                            ServerConfigOptions.MasterServerConfigOptions.WORKER_GROUP_ENABLED
                                    .key()));
        }
        Map<String, Set<String>> groups = current.getDefinition().getGroups();
        if (!groups.containsKey(workerGroup)) {
            throw new JobException(
                    String.format(
                            "The job sets `%s = \"%s\"`, but this worker group is not defined. "
                                    + "Defined worker groups: %s and the built-in '%s'.",
                            EnvCommonOptions.WORKER_GROUP.key(),
                            workerGroup,
                            groups.keySet(),
                            DEFAULT_GROUP));
        }
    }

    /**
     * Returns the name that identifies a worker in group definitions.
     *
     * @param workerProfile profile reported by the worker
     * @return the configured {@code worker-name}, or {@code host:port} of the worker when it has no
     *     configured name
     */
    public static String workerName(WorkerProfile workerProfile) {
        Map<String, String> attributes = workerProfile.getAttributes();
        String configuredName =
                attributes == null ? null : attributes.get(Constant.WORKER_NAME_ATTRIBUTE);
        if (configuredName != null && !configuredName.isEmpty()) {
            return configuredName;
        }
        Address address = workerProfile.getAddress();
        return address.getHost() + ":" + address.getPort();
    }

    /**
     * Tells whether a worker name belongs to a group.
     *
     * @param workerGroup group name; null or blank means the built-in default group
     * @param workerName name as returned by {@link #workerName(WorkerProfile)}
     * @return true for a listed member of a defined group, or for any worker that is not excluded
     *     from the built-in default group; false for an undefined group, and for every worker while
     *     no job is placed, see {@link State}
     */
    public boolean isMember(String workerGroup, String workerName) {
        Status current = status;
        return current.getState() == State.READY
                && isMember(current.getDefinition(), workerGroup, workerName);
    }

    private static boolean isMember(
            WorkerGroupDefinition definition, String workerGroup, String workerName) {
        String group = normalize(workerGroup);
        if (DEFAULT_GROUP.equals(group)) {
            return !definition.getExcludedFromDefault().contains(workerName);
        }
        Set<String> members = definition.getGroups().get(group);
        return members != null && members.contains(workerName);
    }

    /**
     * Returns the groups a worker name belongs to, including the built-in default group.
     *
     * @param workerName name as returned by {@link #workerName(WorkerProfile)}
     * @return group names in the order the groups were defined, the built-in default group first;
     *     empty while no job is placed, see {@link State}
     */
    public List<String> groupsOf(String workerName) {
        // Read once, so that an update in between cannot mix two versions in one answer.
        Status currentStatus = status;
        List<String> memberOf = new ArrayList<>();
        if (currentStatus.getState() != State.READY) {
            return memberOf;
        }
        WorkerGroupDefinition current = currentStatus.getDefinition();
        if (isMember(current, DEFAULT_GROUP, workerName)) {
            memberOf.add(DEFAULT_GROUP);
        }
        current.getGroups()
                .forEach(
                        (group, members) -> {
                            if (members.contains(workerName)) {
                                memberOf.add(group);
                            }
                        });
        return memberOf;
    }

    /**
     * Resolves which registered worker owns each worker name.
     *
     * <p>Names are expected to be unique. If two registered workers report the same name, the one
     * that joined the cluster first keeps it and the other one is left out, so it is not scheduled
     * until the first one leaves. Using the cluster join order keeps the decision the same on every
     * master without storing registration history.
     *
     * @param workers currently registered workers
     * @param clusterJoinOrder supplies member addresses in the order they joined the cluster; only
     *     consulted when a name is reported more than once
     * @return worker name to the worker that owns it
     */
    public Map<String, WorkerProfile> resolveNameOwners(
            Collection<WorkerProfile> workers, Supplier<List<Address>> clusterJoinOrder) {
        Map<String, WorkerProfile> owners = new LinkedHashMap<>();
        Map<Address, Integer> joinRank = null;
        for (WorkerProfile worker : workers) {
            String name = workerName(worker);
            WorkerProfile owner = owners.get(name);
            if (owner == null) {
                owners.put(name, worker);
                continue;
            }
            if (joinRank == null) {
                joinRank = rank(clusterJoinOrder.get());
            }
            if (joinedEarlier(worker.getAddress(), owner.getAddress(), joinRank)) {
                owners.put(name, worker);
            }
        }
        return owners;
    }

    /**
     * Narrows registered workers to the members of a group.
     *
     * @param workerGroup group name; null or blank means the built-in default group
     * @param workers currently registered workers
     * @param clusterJoinOrder supplies member addresses in the order they joined the cluster
     * @return the workers that own their name and are members of the group; empty for an undefined
     *     group, and for every group while no job is placed, see {@link State}
     */
    public List<WorkerProfile> filterMembers(
            String workerGroup,
            Collection<WorkerProfile> workers,
            Supplier<List<Address>> clusterJoinOrder) {
        // Read once, so that every worker is judged against the same version.
        Status currentStatus = status;
        List<WorkerProfile> members = new ArrayList<>();
        if (currentStatus.getState() != State.READY) {
            // Not the built-in default group either: which workers are kept out of it is part of
            // what cannot be used right now.
            return members;
        }
        WorkerGroupDefinition current = currentStatus.getDefinition();
        resolveNameOwners(workers, clusterJoinOrder)
                .forEach(
                        (name, worker) -> {
                            if (isMember(current, workerGroup, name)) {
                                members.add(worker);
                            }
                        });
        return members;
    }

    private static Map<Address, Integer> rank(List<Address> clusterJoinOrder) {
        Map<Address, Integer> joinRank = new HashMap<>();
        for (int i = 0; i < clusterJoinOrder.size(); i++) {
            joinRank.putIfAbsent(clusterJoinOrder.get(i), i);
        }
        return joinRank;
    }

    private static boolean joinedEarlier(
            Address candidate, Address current, Map<Address, Integer> joinRank) {
        int candidateRank = joinRank.getOrDefault(candidate, Integer.MAX_VALUE);
        int currentRank = joinRank.getOrDefault(current, Integer.MAX_VALUE);
        if (candidateRank != currentRank) {
            return candidateRank < currentRank;
        }
        // Neither address is a known member: fall back to a stable order.
        return candidate.toString().compareTo(current.toString()) < 0;
    }
}
