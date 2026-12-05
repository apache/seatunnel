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

import org.apache.seatunnel.engine.common.config.server.ConnectorJarStorageConfig;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.ConnectorJarType;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.store.ConnectorJarRefCountStore;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.List;
import java.util.Timer;
import java.util.TimerTask;
import java.util.function.Consumer;

import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkNotNull;

@Slf4j
public class SharedConnectorJarStorageStrategy extends AbstractConnectorJarStorageStrategy {

    private final ConnectorJarRefCountStore<ConnectorJarIdentifier> connectorJarRefCounters;

    /** Time interval (ms) to run the cleanup task; also used as the default TTL. */
    private final long cleanupInterval;

    /** Timer task to execute the cleanup at regular intervals. */
    private final Timer cleanupTimer;

    public SharedConnectorJarStorageStrategy(
            ConnectorJarStorageConfig connectorJarStorageConfig, EngineMember seaTunnelServer) {
        super(connectorJarStorageConfig, seaTunnelServer);
        this.connectorJarRefCounters =
                seaTunnelServer.getEngineContext().getStateStores().connectorJarRefCountStore();
        // Initializing the cleanup task
        this.cleanupTimer = new Timer(true);
        this.cleanupInterval = connectorJarStorageConfig.getCleanupTaskInterval() * 1000;
        this.cleanupTimer.schedule(
                new TimerTask() {
                    @Override
                    public void run() {
                        try {
                            cleanUnusedArchives();
                        } catch (RuntimeException failure) {
                            log.warn("Cannot enumerate unused connector archives", failure);
                        }
                    }
                },
                cleanupInterval,
                cleanupInterval);
    }

    private void cleanUnusedArchives() {
        for (ConnectorJarIdentifier jar : connectorJarRefCounters.unusedKeys()) {
            try {
                deleteConnectorJar(jar);
            } catch (RuntimeException failure) {
                log.warn("Cannot clean shared connector archive " + jar, failure);
            }
        }
    }

    @Override
    public ConnectorJarIdentifier storageConnectorJarFile(long jobId, ConnectorJar connectorJar) {
        return storeForJob(jobId, connectorJar, ignored -> {});
    }

    @Override
    public ConnectorJarIdentifier storeForJob(
            long jobId, ConnectorJar jar, Consumer<ConnectorJarIdentifier> installOnWorkers) {
        ConnectorJarIdentifier id = getConnectorJarIdentifier(jobId, jar);
        connectorJarRefCounters.retain(
                id,
                () -> {
                    if (!storageConnectorJarFileInternal(jar, getStorageLocation(jobId, jar))
                            .isPresent()) {
                        throw new IllegalStateException(
                                "Cannot install shared connector archive " + id.getStoragePath());
                    }
                    installOnWorkers.accept(id);
                });
        return id;
    }

    @Override
    public boolean checkConnectorJarExisted(long jobId, ConnectorJar jar) {
        return connectorJarRefCounters.contains(getConnectorJarIdentifier(jobId, jar));
    }

    public void increaseRefCountForConnectorJar(ConnectorJarIdentifier jar) {
        connectorJarRefCounters.retainIfPresent(jar);
    }

    @Override
    public void deleteConnectorJar(ConnectorJarIdentifier jar) {
        connectorJarRefCounters.deleteIfUnused(
                jar,
                () -> {
                    try {
                        Files.deleteIfExists(Paths.get(jar.getStoragePath()));
                    } catch (IOException e) {
                        throw new UncheckedIOException(
                                "Cannot delete shared connector archive " + jar.getStoragePath(),
                                e);
                    }
                    deleteConnectorJarInExecutionNode(jar);
                });
    }

    @Override
    public void close() {
        cleanupTimer.cancel();
    }

    @Override
    public String getStorageLocationPath(long jobId, ConnectorJar connectorJar) {
        checkNotNull(jobId);
        if (connectorJar.getType() == ConnectorJarType.COMMON_PLUGIN_JAR) {
            return String.format(
                    "%s/%s/%s",
                    storageDir, COMMON_PLUGIN_JAR_STORAGE_PATH, connectorJar.getFileName());
        } else {
            return String.format(
                    "%s/%s/%s",
                    storageDir, CONNECTOR_PLUGIN_JAR_STORAGE_PATH, connectorJar.getFileName());
        }
    }

    @Override
    public void cleanUpWhenJobFinished(
            long jobId, List<ConnectorJarIdentifier> connectorJarIdentifierList) {
        connectorJarIdentifierList.forEach(this::decreaseConnectorJarRefCount);
    }

    public void decreaseConnectorJarRefCount(ConnectorJarIdentifier connectorJarIdentifier) {
        connectorJarRefCounters.release(connectorJarIdentifier);
    }
}
