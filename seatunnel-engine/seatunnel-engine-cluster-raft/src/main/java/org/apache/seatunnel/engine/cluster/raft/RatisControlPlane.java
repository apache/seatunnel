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

package org.apache.seatunnel.engine.cluster.raft;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.lease.WorkerLeaseConfig;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * One running quorum controller: the embedded Ratis log, its client and the coordinator facade.
 *
 * <p>Bootstrapping a quorum control plane means agreeing on three things at once: the metadata
 * group id, the peer list and the coordinator that may write. This class creates them in that order
 * and owns their lifecycle, so engine boot code does not have to know that the group id comes from
 * the metadata directory or that the client must use the server's group.
 *
 * <p>It also runs the lease expiry loop. Fencing is a coordinator duty that must keep running while
 * the node is the leader and stop being attempted after it loses leadership, so the loop checks
 * readiness on every tick instead of relying on a one-off registration.
 */
@Experimental
public final class RatisControlPlane implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(RatisControlPlane.class);

    private final RatisMetadataServer server;
    private final RatisMetadataClient client;
    private final ArbitratedCoordinator coordinator;
    private final ScheduledExecutorService leaseExpiryExecutor;
    private final AtomicBoolean closed = new AtomicBoolean();

    private RatisControlPlane(
            RatisMetadataServer server,
            RatisMetadataClient client,
            ArbitratedCoordinator coordinator,
            ScheduledExecutorService leaseExpiryExecutor) {
        this.server = server;
        this.client = client;
        this.coordinator = coordinator;
        this.leaseExpiryExecutor = leaseExpiryExecutor;
    }

    public static Builder newBuilder() {
        return new Builder();
    }

    /** @return the local controller */
    public RatisMetadataServer server() {
        return server;
    }

    /** @return the majority-committing metadata client bound to this controller's group */
    public RatisMetadataClient client() {
        return client;
    }

    /** @return the coordinator facade over this controller */
    public ArbitratedCoordinator coordinator() {
        return coordinator;
    }

    /** @return true while this node is the ready leader */
    public boolean isCoordinator() {
        return coordinator.isCoordinator();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        leaseExpiryExecutor.shutdownNow();
        try {
            client.close();
        } catch (RuntimeException e) {
            LOG.warn("Failed to close the metadata client", e);
        } finally {
            server.close();
        }
    }

    private void expireLeasesSafely() {
        if (closed.get() || !coordinator.isCoordinator()) {
            return;
        }
        try {
            coordinator.expireLeases();
        } catch (RuntimeException e) {
            // Leadership can disappear between the readiness check and the commit; the next tick
            // retries, so a transient failure is not escalated to the process.
            LOG.debug("Skipped a lease expiry tick", e);
        }
    }

    /** Builds and starts one controller with its lease expiry loop. */
    public static final class Builder {

        private String serverId;
        private File metadataDirectory;
        private String clusterName;
        private final Map<String, String> peers = new LinkedHashMap<>();
        private WorkerLeaseConfig leaseConfig = WorkerLeaseConfig.defaults();
        private int idBlockSize = 1024;
        private boolean formatIfEmpty = true;
        private long leaseExpiryIntervalMillis = 1_000L;

        public Builder setServerId(String serverId) {
            this.serverId = serverId;
            return this;
        }

        public Builder setMetadataDirectory(File metadataDirectory) {
            this.metadataDirectory = metadataDirectory;
            return this;
        }

        /**
         * @param clusterName configured cluster name, also verified against the metadata directory
         */
        public Builder setClusterName(String clusterName) {
            this.clusterName = clusterName;
            return this;
        }

        public Builder addPeer(String peerId, String address) {
            peers.put(peerId, address);
            return this;
        }

        public Builder setLeaseConfig(WorkerLeaseConfig leaseConfig) {
            this.leaseConfig = leaseConfig;
            return this;
        }

        public Builder setIdBlockSize(int idBlockSize) {
            if (idBlockSize <= 0) {
                throw new IllegalArgumentException("idBlockSize must be positive");
            }
            this.idBlockSize = idBlockSize;
            return this;
        }

        public Builder setFormatIfEmpty(boolean formatIfEmpty) {
            this.formatIfEmpty = formatIfEmpty;
            return this;
        }

        /**
         * @param leaseExpiryIntervalMillis how often a leader evaluates worker leases; must be
         *     positive and well below the lease timeout
         */
        public Builder setLeaseExpiryIntervalMillis(long leaseExpiryIntervalMillis) {
            if (leaseExpiryIntervalMillis <= 0) {
                throw new IllegalArgumentException(
                        "leaseExpiryIntervalMillis must be positive, got "
                                + leaseExpiryIntervalMillis);
            }
            this.leaseExpiryIntervalMillis = leaseExpiryIntervalMillis;
            return this;
        }

        /**
         * Starts the controller, the client and the lease expiry loop.
         *
         * @return the running control plane; close it to release the directory lock
         * @throws IOException when the controller cannot start
         */
        public RatisControlPlane start() throws IOException {
            Objects.requireNonNull(serverId, "serverId");
            Objects.requireNonNull(metadataDirectory, "metadataDirectory");
            RatisMetadataServer.Builder serverBuilder =
                    RatisMetadataServer.newBuilder()
                            .setServerId(serverId)
                            .setStorageDirectory(metadataDirectory)
                            .setFormatIfEmpty(formatIfEmpty);
            if (clusterName != null) {
                serverBuilder.setClusterName(clusterName);
            }
            for (Map.Entry<String, String> peer : peers.entrySet()) {
                serverBuilder.addPeer(peer.getKey(), peer.getValue());
            }

            RatisMetadataServer server = serverBuilder.start();
            RatisMetadataClient client = null;
            ScheduledExecutorService executor = null;
            try {
                RatisMetadataClient.Builder clientBuilder =
                        RatisMetadataClient.newBuilder().setGroupId(server.getGroupId().getUuid());
                for (Map.Entry<String, String> peer : peers.entrySet()) {
                    clientBuilder.addPeer(peer.getKey(), peer.getValue());
                }
                client = clientBuilder.build();
                ArbitratedCoordinator coordinator =
                        new ArbitratedCoordinator(server, client, leaseConfig, idBlockSize);

                executor =
                        Executors.newSingleThreadScheduledExecutor(
                                runnable -> {
                                    Thread thread =
                                            new Thread(
                                                    runnable,
                                                    "seatunnel-quorum-lease-expiry-" + serverId);
                                    thread.setDaemon(true);
                                    return thread;
                                });
                RatisControlPlane plane =
                        new RatisControlPlane(server, client, coordinator, executor);
                executor.scheduleWithFixedDelay(
                        plane::expireLeasesSafely,
                        leaseExpiryIntervalMillis,
                        leaseExpiryIntervalMillis,
                        TimeUnit.MILLISECONDS);
                return plane;
            } catch (RuntimeException e) {
                if (executor != null) {
                    executor.shutdownNow();
                }
                if (client != null) {
                    client.close();
                }
                server.close();
                throw e;
            }
        }
    }
}
