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
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;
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
 * <p>While a master takes over, the previous master can still be storing a change. Every version is
 * therefore stored only once, and a master stores a new version when it takes over, so that a write
 * of the previous master fails instead of replacing or following what the new master works with,
 * see {@link #load()}.
 *
 * <p>That settles a change that was on its way when the master changed. A node that has not noticed
 * yet that it was replaced can still store a change after that, and a call that stores a version
 * can fail although it took effect. The active master therefore compares the stored definition with
 * its own every few seconds and continues with the stored one if that is newer, see {@link
 * #refresh()}.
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

    /** The admission of a job whose group cannot be deleted, so that nothing is noted for it. */
    private static final JobAdmission NOTHING_NOTED = () -> {};

    /**
     * How often a master reads the definition again while it takes it over, because another node
     * stored a version in between. One attempt is used up for each such version, and only a change
     * that was on its way when the master changed can be stored then.
     */
    private static final int TAKE_OVER_ATTEMPTS = 5;

    private static final String NOT_THE_ACTIVE_MASTER =
            "This node is not the active master any more, so it does not change the worker "
                    + "groups. Repeat the change.";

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
     * Orders updates against the step in which a job submission checks its group, see {@link
     * #admitJob}. A submission only holds it for that step, not while it prepares the job. It is
     * fair, so that a steady stream of submissions cannot keep an update waiting forever.
     */
    private final ReentrantReadWriteLock definitionLock = new ReentrantReadWriteLock(true);

    /**
     * The jobs that are being submitted: their group was checked and they are not registered yet,
     * see {@link #admitJob}.
     */
    private final Set<JobBeingSubmitted> jobsBeingSubmitted = ConcurrentHashMap.newKeySet();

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
     * Reads the stored definition and takes it over. It is called when this node becomes the active
     * master, before any job is scheduled, so that the new master continues with the groups the
     * previous master wrote.
     *
     * <p>The definition is stored once more, unchanged, as the next version. The previous master
     * can still have a change on its way while this node takes over. That change was made for the
     * same version number, so it finds the number taken and is rejected. Without this, it could be
     * stored after this master has read the definition, and this master would go on with groups
     * that differ from the stored ones until the next change or the next master. A change that was
     * stored before this master wrote is read here and stays in effect.
     *
     * <p>A cluster that has not defined a group stores a definition without groups: every
     * registered worker belongs to the built-in default group.
     *
     * <p>If the newest stored document cannot be read, the manager is {@link State#UNREADABLE}
     * afterwards and nothing is stored.
     *
     * @throws IllegalStateException if other nodes kept storing versions while this node took the
     *     definition over, or if the cluster state holds no version after this node stored one;
     *     nothing is loaded then and the call can be repeated
     */
    public void load() {
        if (!enabled) {
            return;
        }
        Status loaded = takeOver(storeSupplier.get());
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
     * Compares the stored definition with the one this master works with, and continues with the
     * stored one if it is newer. The resource manager of the active master calls it every few
     * seconds.
     *
     * <p>Normally nothing newer is stored, because only this master stores versions. It can happen
     * for a short time while the master changes: a node that has not noticed yet that it was
     * replaced can still store a change, and so can one of two nodes that took the same version
     * over at the same time. A version is also stored without this manager knowing it when the call
     * that stored it failed afterwards. In each case the stored version is the one that the next
     * master reads, so this master does not go on placing jobs with another one.
     *
     * <p>Nothing is stored and nothing is removed here. A stored definition that is older than the
     * one in use, or missing, is left alone: that is not a newer decision of another node.
     *
     * @return true if this manager continues with a newer stored version now
     */
    public boolean refresh() {
        if (!enabled) {
            return false;
        }
        WorkerGroupStateStore store = storeSupplier.get();
        // Compared without the lock first. Nearly every call ends here, and it must not make job
        // submissions wait for a lock that is asked for every few seconds.
        if (!isNewerThanInUse(store.readAll())) {
            return false;
        }
        definitionLock.writeLock().lock();
        try {
            // Read again with the lock: a change of this node that was being stored when the
            // versions were compared is in use by now.
            NavigableMap<Long, String> stored = store.readAll();
            if (!isNewerThanInUse(stored)) {
                return false;
            }
            Status previous = status;
            Status newest = read(stored);
            status = newest;
            log.warn(
                    "Version {} of the worker group definition is stored, and this node works "
                            + "with version {}. Another node stored it, as can happen while the "
                            + "master changes, or a call of this node failed after it had stored "
                            + "it. This node continues with the stored definition: state {} -> "
                            + "{}, groups {} -> {}, workers excluded from '{}': {} -> {}",
                    newest.getDefinition().getVersion(),
                    previous.getDefinition().getVersion(),
                    previous.getState(),
                    newest.getState(),
                    previous.getDefinition().getGroups(),
                    newest.getDefinition().getGroups(),
                    DEFAULT_GROUP,
                    previous.getDefinition().getExcludedFromDefault(),
                    newest.getDefinition().getExcludedFromDefault());
            return true;
        } finally {
            definitionLock.writeLock().unlock();
        }
    }

    private boolean isNewerThanInUse(NavigableMap<Long, String> stored) {
        return !stored.isEmpty() && stored.lastKey() > status.getDefinition().getVersion();
    }

    /**
     * Reads the stored definition and stores it again as the next version, see {@link #load()}.
     *
     * <p>The stored document is stored again as it is, with only its version number changed. A
     * document that a node of a newer version wrote therefore keeps the fields this node does not
     * know.
     *
     * @return what this master works with: the version it stored, or the document that cannot be
     *     read
     */
    private static Status takeOver(WorkerGroupStateStore store) {
        for (int attempt = 1; attempt <= TAKE_OVER_ATTEMPTS; attempt++) {
            NavigableMap<Long, String> documents = store.readAll();
            Status stored = read(documents);
            if (stored.getState() == State.UNREADABLE) {
                // No version is put on top of a document that cannot be read: the newest stored
                // version would then be one that an administrator has not recovered.
                return stored;
            }
            WorkerGroupDefinition previous = stored.getDefinition();
            WorkerGroupDefinition next = previous.withVersion(previous.getVersion() + 1);
            String nextDocument =
                    documents.isEmpty()
                            ? next.toJson()
                            : WorkerGroupDefinition.documentWithVersion(
                                    documents.lastEntry().getValue(), next.getVersion());
            if (!storeAsNewest(store, next.getVersion(), nextDocument)) {
                log.info(
                        "Another node stored version {} of the worker group definition while "
                                + "this node took the definition over. The definition is read "
                                + "again (attempt {} of {}).",
                        next.getVersion(),
                        attempt,
                        TAKE_OVER_ATTEMPTS);
                continue;
            }
            if (stored.getState() == State.RECOVERING) {
                // Nothing is removed: the document that could not be read stays until placement
                // is resumed.
                return new Status(
                        State.RECOVERING,
                        next,
                        stored.getUnreadableVersion(),
                        stored.getUnreadableDocument());
            }
            store.removeVersionsBelow(next.getVersion() - 1);
            return new Status(State.READY, next, null, null);
        }
        throw new IllegalStateException(
                String.format(
                        "The worker group definition could not be taken over: other nodes stored a "
                                + "new version %d times while this node read it.",
                        TAKE_OVER_ATTEMPTS));
    }

    /**
     * Stores a version of the definition, unless another node has stored one since this master read
     * the definition.
     *
     * <p>A version is stored only once, so a write for a version number that another node has used
     * fails. That alone does not catch a write that is so late that the version number it was made
     * for has been removed again with the old versions. The stored versions are therefore read
     * back: the write only counts if it is the newest one.
     *
     * <p>A document that does not count stays where it is until old versions are removed the next
     * time. It is below the newest version, so no node reads it as the definition.
     *
     * @param version the version number to store the document under
     * @param document the document of that version
     * @return true if the version is stored and no higher version is; false if another node stored
     *     this or a higher version, in which case the caller has to read the definition again
     * @throws IllegalStateException if no version is stored after the write, which means that the
     *     cluster state lost the definition
     */
    private static boolean storeAsNewest(
            WorkerGroupStateStore store, long version, String document) {
        if (!store.writeIfAbsent(version, document)) {
            return false;
        }
        NavigableMap<Long, String> stored = store.readAll();
        if (stored.isEmpty()) {
            // Not taken for a version of another node: this node would go on without any group.
            throw new IllegalStateException(
                    String.format(
                            "Version %d of the worker group definition was stored, but no version "
                                    + "is in the cluster state any more.",
                            version));
        }
        return stored.lastKey() == version;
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
     * placed again. A job that is being submitted counts as well, see {@link #admitJob}.
     *
     * <p>A change never lowers the version, and none removes the stored document it replaces: only
     * the documents before that one are removed, and none at all while the groups are recovered.
     *
     * <p>A change is stored as a version that no node has stored before. If another master stored a
     * version in the meantime, which can only happen while the active master changes, the change is
     * not confirmed: this manager reads the stored definition again and the caller is told to do
     * the same and to repeat the change. A node that knows it is not the active master any more
     * does not store anything, and does not answer a change that asks for what is already there
     * either.
     *
     * <p>If a call to the cluster state fails, its exception is passed on and this manager keeps
     * the definition it has. When the version was stored all the same, {@link #refresh()} brings
     * this manager to it.
     *
     * @param change the change to apply
     * @param jobsByGroup supplies the ids of the running and pending jobs of each group; only
     *     consulted when the change deletes a group
     * @param stillActiveMaster tells whether this node is still the active master it was when it
     *     accepted the change; asked when the change is taken up and again right before it is
     *     stored
     * @return the definition that is in effect after the call; the current one, unchanged, when the
     *     change asks for what is already there
     * @throws IllegalArgumentException if worker groups are disabled or the change is malformed
     * @throws WorkerGroupNotFoundException if the group is not defined, or the worker to remove is
     *     not a member of the group
     * @throws WorkerGroupConflictException if the change is based on another version, deletes a
     *     group that jobs still use, does not fit the {@link State} the manager is in, or cannot be
     *     stored because this node is not the active master any more or another master stored a
     *     version in the meantime
     * @throws IllegalStateException if the cluster state holds no version after the change was
     *     stored, which means that it lost the definition
     */
    public WorkerGroupDefinition update(
            WorkerGroupChange change,
            Supplier<Map<String, ? extends Collection<Long>>> jobsByGroup,
            BooleanSupplier stillActiveMaster) {
        if (!enabled) {
            throw new IllegalArgumentException(
                    String.format(
                            "Worker groups are not enabled on this cluster. Set `%s.%s: true` in "
                                    + "seatunnel.yaml of the master nodes.",
                            ServerConfigOptions.MasterServerConfigOptions.WORKER_GROUP.key(),
                            ServerConfigOptions.MasterServerConfigOptions.WORKER_GROUP_ENABLED
                                    .key()));
        }
        if (!stillActiveMaster.getAsBoolean()) {
            throw new WorkerGroupConflictException(NOT_THE_ACTIVE_MASTER);
        }
        definitionLock.writeLock().lock();
        try {
            Status current = status;
            switch (change.getType()) {
                case RECOVER:
                    return recover(current, change, stillActiveMaster);
                case RESUME:
                    return resume(current, change, stillActiveMaster);
                default:
                    return changeMembership(current, change, jobsByGroup, stillActiveMaster);
            }
        } finally {
            definitionLock.writeLock().unlock();
        }
    }

    /**
     * Stores the version that a change leads to. Every change goes through this method, the
     * recovery and the resumption included. Called with the definition lock held.
     *
     * @throws WorkerGroupConflictException if this node is not the active master any more, or if
     *     another version was stored in the meantime; in the second case the stored definition has
     *     been read again
     */
    private void publish(
            WorkerGroupStateStore store,
            WorkerGroupDefinition next,
            BooleanSupplier stillActiveMaster) {
        if (!stillActiveMaster.getAsBoolean()) {
            throw new WorkerGroupConflictException(NOT_THE_ACTIVE_MASTER);
        }
        if (storeAsNewest(store, next.getVersion(), next.toJson())) {
            return;
        }
        // Continue with what a master that takes over would read, and not with a definition
        // that is not the stored one any more.
        status = read(store.readAll());
        long storedVersion = status.getDefinition().getVersion();
        log.warn(
                "Version {} of the worker group definition was not stored as the newest one, "
                        + "because another version was stored in the meantime, as happens when "
                        + "another master takes over. This node continues with the stored "
                        + "definition, version {}.",
                next.getVersion(),
                storedVersion);
        // Not "was not applied": a master that took over may have read the change before it
        // stored its own version, and then the change is in effect.
        throw new WorkerGroupConflictException(
                String.format(
                        "The change was not confirmed, because another version of the worker "
                                + "group definition was stored in the meantime, as happens when "
                                + "another master takes over. The definition is at version %d "
                                + "now. Read it again and repeat the change if it is not there.",
                        storedVersion));
    }

    /** Changes one group or one of its workers. Called with the definition lock held. */
    private WorkerGroupDefinition changeMembership(
            Status currentStatus,
            WorkerGroupChange change,
            Supplier<Map<String, ? extends Collection<Long>>> jobsByGroup,
            BooleanSupplier stillActiveMaster) {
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
            // The jobs that are being submitted are read before the registered ones. A submission
            // registers its job before it drops its note, so a job whose note is gone by now is
            // found among the registered jobs. Read the other way round, a job that is registered
            // between the two reads would be in neither.
            List<JobBeingSubmitted> beingSubmitted = new ArrayList<>(jobsBeingSubmitted);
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
                Set<Long> submittedJobIds = new TreeSet<>();
                for (JobBeingSubmitted job : beingSubmitted) {
                    if (deletedGroup.equals(job.workerGroup)) {
                        submittedJobIds.add(job.jobId);
                    }
                }
                if (!submittedJobIds.isEmpty()) {
                    throw new WorkerGroupConflictException(
                            String.format(
                                    "Worker group '%s' is used by jobs %s that are being "
                                            + "submitted and cannot be deleted. Stop these jobs "
                                            + "once they are submitted, or repeat the deletion "
                                            + "if their submission fails.",
                                    deletedGroup, submittedJobIds));
                }
            }
        }
        boolean recovering = currentStatus.getState() == State.RECOVERING;
        WorkerGroupDefinition next =
                requested.withVersion(current.getVersion() + 1).withRecovering(recovering);
        // Store first: this master goes on with a version only after it is stored. If the call
        // fails, its exception is passed on and the definition in use stays as it is. When the
        // version was stored all the same, refresh() brings this master to it.
        WorkerGroupStateStore store = storeSupplier.get();
        publish(store, next, stillActiveMaster);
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
    private WorkerGroupDefinition recover(
            Status currentStatus, WorkerGroupChange change, BooleanSupplier stillActiveMaster) {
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
        // Right above the document that cannot be read. If another master has stored a version
        // since this one read the definition, that number or a higher one is taken, and the
        // recovery is refused like any other change that was overtaken.
        long nextVersion = unreadableVersion + 1;
        WorkerGroupDefinition next =
                (readable == null ? WorkerGroupDefinition.EMPTY : readable)
                        .withVersion(nextVersion)
                        .withRecovering(true);
        publish(store, next, stillActiveMaster);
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
    private WorkerGroupDefinition resume(
            Status currentStatus, WorkerGroupChange change, BooleanSupplier stillActiveMaster) {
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
        publish(store, next, stillActiveMaster);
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
     * Validates the worker group of a job that is being submitted, as {@link #checkJobWorkerGroup}
     * does, and keeps that group from being deleted until the returned admission is closed.
     *
     * <p>A submission checks the group first and registers the job later. In between it prepares
     * the job, which takes as long as the sinks of the job need to apply their save mode. If the
     * group were deleted in that time, a job would be registered that can never be placed. The job
     * is therefore noted as being submitted in the same step that checks its group, and a change
     * that deletes the group is refused while the note is there. Such a change runs either before
     * that step, and the job is rejected, or after it, and the deletion is refused.
     *
     * <p>Nothing waits for the preparation of the job: the definition is only locked for the check
     * and the note. Changes of the groups and other submissions go on meanwhile.
     *
     * <p>The caller closes the admission once the job is among the jobs that {@link #update} is
     * given as the jobs in use, or once the submission failed.
     *
     * @param jobId id of the job, named when the deletion of its group is refused
     * @param envOptions the job's env options, may be null
     * @param jobsWaitForSlots whether a job that gets no slot waits for one on this cluster, as it
     *     does with the WAIT schedule strategy, instead of failing
     * @return the admission to close in a finally block or with try-with-resources
     * @throws JobException if the job is rejected, see {@link #checkJobWorkerGroup}
     */
    public JobAdmission admitJob(
            long jobId, Map<String, Object> envOptions, boolean jobsWaitForSlots) {
        if (!enabled) {
            // No group can be deleted, so nothing is noted. Nothing is locked either: the shared
            // disabled manager must not make the submissions of different clusters contend.
            checkJobWorkerGroup(envOptions, jobsWaitForSlots);
            return NOTHING_NOTED;
        }
        definitionLock.readLock().lock();
        try {
            checkJobWorkerGroup(envOptions, jobsWaitForSlots);
            String workerGroup = resolveJobWorkerGroup(envOptions);
            if (DEFAULT_GROUP.equals(workerGroup)) {
                // The built-in group cannot be deleted.
                return NOTHING_NOTED;
            }
            JobBeingSubmitted job = new JobBeingSubmitted(jobId, workerGroup);
            jobsBeingSubmitted.add(job);
            return job;
        } finally {
            definitionLock.readLock().unlock();
        }
    }

    /** Ends the time in which a job counts as being submitted, see {@link #admitJob}. */
    public interface JobAdmission extends AutoCloseable {
        /** Drops the note of the job. Calling it again does nothing. */
        @Override
        void close();
    }

    /**
     * The note of one job that is being submitted. Two notes are never equal, so a job id that is
     * submitted twice at the same time has two notes, and closing one leaves the other.
     */
    private final class JobBeingSubmitted implements JobAdmission {
        private final long jobId;
        private final String workerGroup;

        private JobBeingSubmitted(long jobId, String workerGroup) {
            this.jobId = jobId;
            this.workerGroup = workerGroup;
        }

        @Override
        public void close() {
            jobsBeingSubmitted.remove(this);
        }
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
