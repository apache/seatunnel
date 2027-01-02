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

package org.apache.seatunnel.engine.core.classloader;

import org.apache.seatunnel.shade.com.google.common.io.Closer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URL;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

/**
 * Grants deployments of one job access to the node's classloader service. Each deployment owns a
 * separate usage so that a failed attempt can roll back without affecting a running one. The
 * service decides which loaders are shared and how long to cache them.
 */
public final class ClassLoaderLease implements AutoCloseable {
    private final ClassLoaderService service;
    private final long jobId;
    private boolean closed;

    private ClassLoaderLease(ClassLoaderService service, long jobId) {
        this.service = Objects.requireNonNull(service, "service");
        this.jobId = jobId;
    }

    /**
     * Opens a lease without loading any jars or taking ownership of the service.
     *
     * @param service node service supplying the loaders
     * @param jobId job whose deployments may use this lease
     * @return a new job lease
     */
    public static ClassLoaderLease open(ClassLoaderService service, long jobId) {
        return new ClassLoaderLease(service, jobId);
    }

    /**
     * Starts tracking references before the first task is deserialized.
     *
     * @return a usage to close on failure or transfer to the running deployment
     * @throws IllegalStateException if the job lease has already been closed
     */
    public synchronized Usage beginUsage() {
        if (closed) {
            throw new IllegalStateException("Classloader lease closed for job " + jobId);
        }
        return new Usage();
    }

    /** Reject new deployments. Existing usages may still acquire and return their loaders. */
    @Override
    public synchronized void close() {
        closed = true;
    }

    /** All successful acquisitions of one deployment, including repeated uses of the same jars. */
    public final class Usage implements AutoCloseable {
        private Closer releases = Closer.create();

        private Usage() {}

        /**
         * Record each reference before returning the loader to the caller. A later deserialization
         * failure does not need to reconstruct the list of jars already acquired.
         *
         * @param jars task classpath in lookup order
         * @return the loader selected by the service
         * @throws IllegalStateException if this usage has already been closed
         */
        public synchronized ClassLoader getOrResolveClassLoader(Collection<URL> jars) {
            if (releases == null) {
                throw new IllegalStateException("Classloader usage closed for job " + jobId);
            }
            List<URL> snapshot = List.copyOf(jars);
            if (service instanceof DefaultClassLoaderService) {
                return ((DefaultClassLoaderService) service)
                        .acquireForLease(jobId, snapshot, releases);
            }
            // Preserve the original get/release contract for other service implementations.
            ClassLoader loader = service.getClassLoader(jobId, snapshot);
            releases.register(() -> service.releaseClassLoader(jobId, snapshot));
            return loader;
        }

        /**
         * Return references once in reverse order, even if one release fails. Detach the cleanup
         * actions first so service callbacks run outside the usage lock.
         */
        @Override
        public void close() {
            Closer pending;
            synchronized (this) {
                pending = releases;
                releases = null;
            }
            if (pending != null) {
                try {
                    pending.close();
                } catch (IOException e) {
                    throw new UncheckedIOException("Failed to release loaders for job " + jobId, e);
                }
            }
        }
    }
}
