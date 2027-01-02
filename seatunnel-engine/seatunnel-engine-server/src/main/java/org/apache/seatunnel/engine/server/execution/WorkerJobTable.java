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

    public WorkerJobTable(ClassLoaderService loaders) {
        this.loaders = Objects.requireNonNull(loaders, "loaders");
    }

    /** Retain the job for this allocation only, even if the physical slot is reused. */
    public synchronized Slot acquireSlot(long jobId) {
        Job job = getOrCreate(jobId);
        job.slots++;
        return new Slot(job);
    }

    /** Retain a deployment while its original allocation is still valid. */
    public synchronized Deployment beginDeployment(Slot slot) {
        requireOpen();
        if (slot.released || jobs.get(slot.job.id) != slot.job) {
            throw new IllegalStateException("Slot is no longer allocated to job " + slot.job.id);
        }
        return new Deployment(slot.job);
    }

    /** Direct local deployments have no allocation to retain on their behalf. */
    public synchronized Deployment beginDeployment(long jobId) {
        return new Deployment(getOrCreate(jobId));
    }

    /** Whether the worker still holds any allocation or execution for this job. */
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
        return jobs.computeIfAbsent(jobId, id -> new Job(id, ClassLoaderLease.open(loaders, id)));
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

        public long jobId() {
            return job.id;
        }

        public boolean isOpen() {
            synchronized (WorkerJobTable.this) {
                return !closed && !released;
            }
        }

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
