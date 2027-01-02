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

import org.apache.seatunnel.engine.core.classloader.ClassLoaderHandle;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderLease;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;

import java.net.URL;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Owns one classloader lease for each job currently using this worker. A slot can outlive a failed
 * deployment, and an execution can outlive its slot while a callback finishes. Both therefore
 * retain the same job independently. A later visit by the same job can start afresh.
 *
 * <p>The table monitor guards admission and reference counts. Loading jars and returning their
 * references never run under this monitor.
 */
public final class WorkerJobTable implements AutoCloseable {
    private final ClassLoaderService loaders;
    private final Map<Long, Job> jobs = new HashMap<>();
    private boolean closed;

    /**
     * Creates an empty table for one worker. The caller retains ownership of the loader service.
     *
     * @param loaders service that applies the worker's configured classloader cache policy
     * @throws NullPointerException if {@code loaders} is null
     */
    public WorkerJobTable(ClassLoaderService loaders) {
        this.loaders = Objects.requireNonNull(loaders, "loaders");
    }

    /**
     * Retains the job for one slot assignment. A later assignment of the same physical slot must
     * acquire a new reference, even when both assignments belong to the same job.
     *
     * @param jobId job receiving the allocation
     * @return a reference owned by the slot service until release or rollback
     * @throws IllegalStateException if the worker has stopped accepting allocations
     */
    public synchronized Slot acquireSlot(long jobId) {
        Job job = getOrCreate(jobId);
        job.slots++;
        return new Slot(job);
    }

    /**
     * Retains a deployment under its original allocation. Closing the slot after admission does not
     * revoke a deployment that still has running tasks or callbacks.
     *
     * @param slot assignment issued by this table
     * @return a reference to transfer to the task group or close on preparation failure
     * @throws IllegalStateException if the slot is no longer valid or this table is closed
     */
    public synchronized Deployment beginDeployment(Slot slot) {
        requireOpen();
        if (slot.released || jobs.get(slot.job.id) != slot.job) {
            throw new IllegalStateException("Slot is no longer allocated to job " + slot.job.id);
        }
        return new Deployment(slot.job);
    }

    /**
     * Admits a direct local deployment without a slot. Slot-bound requests must use {@link
     * #beginDeployment(Slot)} so a released allocation cannot start new work.
     *
     * @param jobId job that owns the deployment
     * @return a deployment reference owned by the caller until publication
     * @throws IllegalStateException if this table is closed
     */
    public synchronized Deployment beginDeployment(long jobId) {
        return new Deployment(getOrCreate(jobId));
    }

    /**
     * Tests local ownership at the time of the call. The same job can return to this worker later.
     *
     * @param jobId job to look up
     * @return whether a slot or deployment still retains this job
     */
    public synchronized boolean containsJob(long jobId) {
        return jobs.containsKey(jobId);
    }

    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException("Worker job table is closed");
        }
    }

    private Job getOrCreate(long jobId) {
        requireOpen();
        return jobs.computeIfAbsent(jobId, id -> new Job(id, loaders.registerClassLoaderLease(id)));
    }

    /** Detach the exact entry. Lease retirement only stops admission and never runs user code. */
    private void retireIfIdle(Job job) {
        if (job.slots == 0 && job.deployments == 0 && jobs.remove(job.id, job)) {
            job.lease.close();
        }
    }

    /** Stop registration. Existing owners still return their references on their normal paths. */
    @Override
    public synchronized void close() {
        closed = true;
    }

    private static final class Job {
        private final long id;
        private final ClassLoaderLease lease;
        private int slots;
        private int deployments;

        private Job(long id, ClassLoaderLease lease) {
            this.id = id;
            this.lease = lease;
        }
    }

    /** A single slot assignment. Neither releasing nor resetting it cancels running callbacks. */
    public final class Slot implements AutoCloseable {
        private final Job job;
        private boolean released;

        private Slot(Job job) {
            this.job = job;
        }

        /**
         * Obtains one independent use of this job for a new deployment.
         *
         * @return the deployment reference to hand to the execution or close on failure
         * @throws IllegalStateException if this slot or the table has closed
         */
        public Deployment beginDeployment() {
            return WorkerJobTable.this.beginDeployment(this);
        }

        /** @return the job that received this assignment, even after release */
        public long jobId() {
            return job.id;
        }

        /** @return whether the assignment can still admit deployments at the time of the call */
        public boolean isOpen() {
            synchronized (WorkerJobTable.this) {
                return !closed && !released;
            }
        }

        /** Returns this assignment once. A later assignment always has its own reference. */
        @Override
        public void close() {
            synchronized (WorkerJobTable.this) {
                if (!released) {
                    released = true;
                    job.slots--;
                    retireIfIdle(job);
                }
            }
        }
    }

    /** All task classpaths acquired by one attempt, starting before the first deserialization. */
    public final class Deployment implements AutoCloseable {
        private final Job job;
        private final ClassLoaderLease.Usage usage;
        private boolean released;

        private Deployment(Job job) {
            this.job = job;
            this.usage = job.lease.beginUsage();
            job.deployments++;
        }

        /**
         * Returns the view used while deserializing tasks. Its lifetime ends with this deployment.
         * Acquiring a loader through the view does not transfer ownership to the task.
         *
         * @return a handle that records acquisitions against this attempt only
         */
        public ClassLoaderHandle getClassLoaderHandle() {
            return usage;
        }

        /**
         * Resolves one task classpath on behalf of this deployment.
         *
         * @param jars connector jars in classpath order
         * @return the loader held until this deployment closes
         * @throws IllegalStateException if the deployment has closed
         */
        public ClassLoader getOrResolveClassLoader(Collection<URL> jars) {
            return usage.getOrResolveClassLoader(jars);
        }

        /** Return only this attempt's references, including those from partial preparation. */
        @Override
        public void close() {
            synchronized (this) {
                if (released) {
                    return;
                }
                released = true;
            }
            try {
                usage.close();
            } finally {
                synchronized (WorkerJobTable.this) {
                    job.deployments--;
                    retireIfIdle(job);
                }
            }
        }
    }
}
