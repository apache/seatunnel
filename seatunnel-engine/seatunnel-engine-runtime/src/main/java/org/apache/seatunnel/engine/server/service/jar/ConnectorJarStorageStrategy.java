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

package org.apache.seatunnel.engine.server.service.jar;

import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;

import java.io.File;
import java.io.Serializable;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Stores connector archives used by jobs and their workers. The returned archive identifiers are
 * carried into deployment and used again when the job releases its references.
 */
public interface ConnectorJarStorageStrategy extends Serializable, AutoCloseable {
    /** Retains an existing archive or installs a newly written archive on the workers. */
    default ConnectorJarIdentifier storeForJob(
            long jobId, ConnectorJar jar, Consumer<ConnectorJarIdentifier> installOnWorkers) {
        if (checkConnectorJarExisted(jobId, jar)) {
            return getConnectorJarIdentifier(jobId, jar);
        }
        ConnectorJarIdentifier id = storageConnectorJarFile(jobId, jar);
        installOnWorkers.accept(id);
        return id;
    }

    /** Releases the storage resources held by this strategy. */
    @Override
    default void close() {}

    /** Returns the storage path selected for this job and connector archive. */
    String getStorageLocationPath(long jobId, ConnectorJar connectorJar);

    /** Resolves the physical file used to store this archive for the job. */
    File getStorageLocation(long jobId, ConnectorJar connectorJar);

    /** Stores the archive and returns the identifier used for deployment and cleanup. */
    ConnectorJarIdentifier storageConnectorJarFile(long jobId, ConnectorJar connectorJar);

    /**
     * Writes the archive to the supplied local file and returns the resulting path if one is
     * available.
     */
    Optional<Path> storageConnectorJarFileInternal(ConnectorJar connectorJar, File storageLocation);

    /** Returns whether the strategy already holds this connector archive for the job. */
    boolean checkConnectorJarExisted(long jobId, ConnectorJar connectorJar);

    /** Resolves the deployment identifier for this job and connector archive. */
    ConnectorJarIdentifier getConnectorJarIdentifier(long jobId, ConnectorJar connectorJar);

    /** Deletes the stored connector archive identified by the supplied deployment identifier. */
    void deleteConnectorJar(ConnectorJarIdentifier connectorJarIdentifier);

    /** Removes the worker-local copy of the identified connector archive. */
    void deleteConnectorJarInExecutionNode(ConnectorJarIdentifier connectorJarIdentifier);

    /** Deletes the local archive at the specified storage location. */
    void deleteConnectorJarInternal(File storageLocation);

    /** Releases the listed connector archives on behalf of the finished job. */
    void cleanUpWhenJobFinished(
            long jobId, List<ConnectorJarIdentifier> connectorJarIdentifierList);
}
