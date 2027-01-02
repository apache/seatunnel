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

package org.apache.seatunnel.engine.server.execution;

import org.apache.seatunnel.common.utils.TemporaryClassLoaderContext;
import org.apache.seatunnel.common.utils.function.ConsumerWithException;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;

import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;

import java.net.URL;
import java.util.Collection;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Worker-side runtime context for one deployment of a task group.
 *
 * <p>{@link TaskGroupLocation} identifies the logical task group and is reused after restore. In
 * contrast, {@code executionId} identifies this particular deployment. Equality and hash code are
 * therefore based only on the immutable execution ID so this context can safely be used as the key
 * for execution-scoped resources.
 *
 * <p>Mutable fields such as {@code taskGroup}, {@code classLoaders}, and {@code jars} must never
 * participate in {@code equals} or {@code hashCode}. Changing those fields after inserting this
 * context into a map must not change its key.
 */
@Slf4j
public class TaskGroupContext {

    /**
     * Globally unique ID of this deployment attempt.
     *
     * <p>The master generates a new ID whenever it deploys the task group and sends it to the
     * worker through {@code TaskGroupImmutableInformation}. It is immutable because this field is
     * the complete identity used by {@link #equals(Object)} and {@link #hashCode()}.
     */
    @Getter private final long executionId;

    /**
     * Runtime task group created for this deployment.
     *
     * <p>It contains the executable tasks and their shared lifecycle state. Worker operations use
     * it to locate and control a task after resolving the active context. The reference is mutable
     * for lifecycle management, so it is deliberately excluded from equality and hash code.
     */
    @Getter @Setter private TaskGroup taskGroup;

    /**
     * Classloader used by each task, indexed by task ID.
     *
     * <p>The worker keeps these references for task execution and clears them when this deployment
     * finishes, allowing the deployment's classloaders to be reclaimed. This mutable cleanup state
     * must not affect the context's map-key identity.
     */
    @Getter @Setter private volatile ConcurrentHashMap<Long, ClassLoader> classLoaders;

    /**
     * Connector/plugin jar URLs acquired for each task, indexed by task ID.
     *
     * <p>These are lookup metadata. The deployment owns the actual acquisitions, including repeated
     * jar sets and acquisitions made before the task ID is known.
     */
    @Getter @Setter private ConcurrentHashMap<Long, Collection<URL>> jars;

    /** One initial user for the group. The tracker admits additional users before handing off. */
    private int resourceUsers = 1;

    private boolean checkpointOpen = true;
    private boolean retainedForCheckpoint;
    private WorkerJobTable.Deployment deployment;

    /** A locally supplied group can borrow loaders without owning their release. */
    public TaskGroupContext(
            long executionId,
            TaskGroup taskGroup,
            ConcurrentHashMap<Long, ClassLoader> classLoaders,
            ConcurrentHashMap<Long, Collection<URL>> jars) {
        this(executionId, taskGroup, classLoaders, jars, null);
    }

    /** Bind all references acquired during preparation to this particular execution. */
    public TaskGroupContext(
            long executionId,
            TaskGroup taskGroup,
            ConcurrentHashMap<Long, ClassLoader> classLoaders,
            ConcurrentHashMap<Long, Collection<URL>> jars,
            WorkerJobTable.Deployment deployment) {
        this.deployment = deployment;
        this.executionId = executionId;
        this.taskGroup = taskGroup;
        this.classLoaders = classLoaders;
        this.jars = jars;
    }

    public ClassLoader getClassLoader(long taskId) {
        // Cleanup can clear the field between the null check and the lookup.
        ConcurrentHashMap<Long, ClassLoader> loaders = classLoaders;
        if (loaders == null) {
            return null;
        }
        return loaders.get(taskId);
    }

    /** Reserve users while the tracker still owns its initial reference. */
    public synchronized void retainResources(int count) {
        if (resourceUsers == 0 || count < 0) {
            throw new IllegalStateException("Cannot retain execution " + executionId);
        }
        resourceUsers += count;
    }

    /**
     * A finished connector may still receive the final checkpoint after a master failover. Retain
     * its context without keeping the tracker, worker futures or timers alive.
     */
    public synchronized void retainForCheckpoint() {
        if (checkpointOpen && !retainedForCheckpoint) {
            retainResources(1);
            retainedForCheckpoint = true;
        }
    }

    /** Stop admission before dropping the finished context's reference. */
    public void closeCheckpointAccess() {
        synchronized (this) {
            checkpointOpen = false;
            if (!retainedForCheckpoint) {
                return;
            }
            retainedForCheckpoint = false;
        }
        releaseResources();
    }

    /** Keep this execution's loader until the callback returns, even if cleanup runs meanwhile. */
    public void runCheckpointCallback(long taskId, ConsumerWithException<Task> callback)
            throws Exception {
        synchronized (this) {
            if (!checkpointOpen || resourceUsers == 0) {
                throw new TaskGroupContextNotFoundException(
                        "Checkpoint access closed for execution " + executionId);
            }
            retainResources(1);
        }
        try (TemporaryClassLoaderContext ignored =
                TemporaryClassLoaderContext.of(getClassLoader(taskId))) {
            callback.accept(taskGroup.getTask(taskId));
        } finally {
            releaseResources();
        }
    }

    /** Only the last user detaches the classpaths. Never call the loader service under a lock. */
    public void releaseResources() {
        WorkerJobTable.Deployment owned;
        synchronized (this) {
            if (resourceUsers == 0) {
                throw new IllegalStateException("Already released execution " + executionId);
            }
            if (--resourceUsers != 0) {
                return;
            }
            classLoaders = null;
            owned = deployment;
            deployment = null;
        }
        if (owned != null) {
            try {
                owned.close();
            } catch (Throwable failure) {
                log.error("Failed to return loaders for execution {}", executionId, failure);
            }
        }
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (other == null || getClass() != other.getClass()) {
            return false;
        }
        TaskGroupContext that = (TaskGroupContext) other;
        return executionId == that.executionId;
    }

    @Override
    public int hashCode() {
        return Long.hashCode(executionId);
    }
}
