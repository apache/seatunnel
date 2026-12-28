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

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.engine.common.config.SeaTunnelProperties;
import org.apache.seatunnel.engine.common.config.server.ConnectorJarStorageConfig;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.server.runtime.CoordinatorRuntime;
import org.apache.seatunnel.engine.server.task.operation.DeleteConnectorJarInExecutionNode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.hazelcast.cluster.Address;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkNotNull;

public abstract class AbstractConnectorJarStorageStrategy implements ConnectorJarStorageStrategy {

    protected static final Logger LOGGER =
            LoggerFactory.getLogger(AbstractConnectorJarStorageStrategy.class);

    protected static final String COMMON_PLUGIN_JAR_STORAGE_PATH = "/plugins";

    protected static final String CONNECTOR_PLUGIN_JAR_STORAGE_PATH = "/connectors";

    protected String storageDir;

    protected final ConnectorJarStorageConfig connectorJarStorageConfig;

    /**
     * Control plane of the node that owns the stored files.
     *
     * <p>This used to be a Hazelcast {@code NodeEngine}. The strategy only needs the member view
     * and a way to reach a member, so the same code stores and distributes jars on either control
     * plane.
     */
    protected final CoordinatorRuntime coordinatorRuntime;

    public AbstractConnectorJarStorageStrategy(
            ConnectorJarStorageConfig connectorJarStorageConfig,
            CoordinatorRuntime coordinatorRuntime) {
        this.coordinatorRuntime = coordinatorRuntime;
        checkNotNull(connectorJarStorageConfig);
        this.connectorJarStorageConfig = connectorJarStorageConfig;
        this.storageDir = getConnectorJarStorageDir();
    }

    @Override
    public File getStorageLocation(long jobId, ConnectorJar connectorJar) {
        checkNotNull(jobId);
        File file = new File(getStorageLocationPath(jobId, connectorJar));
        try {
            Files.createDirectories(file.getParentFile().toPath());
        } catch (IOException e) {
            LOGGER.warn(
                    String.format(
                            "The creation of directories : %s for the connector jar storage path has failed.",
                            file.getParentFile().toPath()));
        }
        return file;
    }

    @Override
    public ConnectorJarIdentifier getConnectorJarIdentifier(long jobId, ConnectorJar connectorJar) {
        return ConnectorJarIdentifier.of(connectorJar, getStorageLocationPath(jobId, connectorJar));
    }

    @Override
    public Optional<Path> storageConnectorJarFileInternal(
            ConnectorJar connectorJar, File storageFile) {
        boolean success = false;
        try {
            if (!storageFile.exists()) {
                Files.write(storageFile.toPath(), connectorJar.getData());
            } else {
                LOGGER.warn(
                        String.format(
                                "File storage for an existing file %s. This may indicate a duplicate upload. Ignoring newest upload.",
                                storageFile));
            }
            success = true;
        } catch (IOException ioe) {
            LOGGER.warn(
                    String.format(
                            "The connector jar package file %s storage failed.", storageFile));
        } finally {
            if (!success) {
                // delete storageFile from a failed download
                if (!storageFile.delete() && storageFile.exists()) {
                    // An exception occurred and the file that failed to write needs to be cleared.
                    LOGGER.warn(
                            String.format(
                                    "Could not delete the corrupted connector jar package file %s.",
                                    storageFile));
                }
            }
        }
        return success ? Optional.of(storageFile.toPath()) : Optional.empty();
    }

    private String getConnectorJarStorageDir() {
        String userDefinedStoragePath = connectorJarStorageConfig.getStoragePath();
        if (StringUtils.isNotBlank(userDefinedStoragePath)) {
            return new File(userDefinedStoragePath).getAbsolutePath();
        } else {
            // get SeatunnelHome
            return new File(
                            System.getProperty(
                                    SeaTunnelProperties.SEATUNNEL_HOME.getName(),
                                    SeaTunnelProperties.SEATUNNEL_HOME.getDefaultValue()))
                    .getAbsolutePath();
        }
    }

    @Override
    public void deleteConnectorJarInternal(File storageFile) {
        if (!storageFile.delete() && storageFile.exists()) {
            LOGGER.warn(String.format("Failed to delete connector jar file %s", storageFile));
        }
    }

    @Override
    public void deleteConnectorJarInExecutionNode(ConnectorJarIdentifier connectorJarIdentifier) {
        Address localAddress = coordinatorRuntime.localAddress();
        for (Address address : coordinatorRuntime.members()) {
            if (address.equals(localAddress)) {
                continue;
            }
            try {
                coordinatorRuntime
                        .callWorker(
                                address,
                                new DeleteConnectorJarInExecutionNode(connectorJarIdentifier))
                        .whenComplete(
                                (response, failure) -> {
                                    if (failure != null) {
                                        // Cleanup is best effort: a worker that is gone has no
                                        // file left to delete, and a dead node must not keep a
                                        // finished job from being cleaned up.
                                        LOGGER.warn(
                                                "Failed to delete connector jar {} on member {}",
                                                connectorJarIdentifier.getFileName(),
                                                address,
                                                failure);
                                    }
                                });
            } catch (RuntimeException e) {
                LOGGER.warn(
                        "Failed to delete connector jar {} on member {}",
                        connectorJarIdentifier.getFileName(),
                        address,
                        e);
            }
        }
    }
}
