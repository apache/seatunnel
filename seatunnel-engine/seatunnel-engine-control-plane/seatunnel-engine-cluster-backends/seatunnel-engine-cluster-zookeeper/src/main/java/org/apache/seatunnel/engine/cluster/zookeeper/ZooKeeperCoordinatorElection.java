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

package org.apache.seatunnel.engine.cluster.zookeeper;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.CoordinatorElection;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.api.ACLProvider;
import org.apache.curator.framework.recipes.leader.LeaderLatch;
import org.apache.curator.framework.recipes.leader.Participant;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.data.ACL;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Experimental ZooKeeper election. Each candidate publishes its engine RPC endpoint in a
 * session-owned sequential node. The lowest sequence wins. Losing the connection invalidates both
 * the local role and the cached endpoint until a connected read has observed the current election.
 * Observers never start the latch and can run with read-only ZooKeeper credentials.
 */
@Experimental
public final class ZooKeeperCoordinatorElection implements CoordinatorElection {
    private static final Logger LOG = LoggerFactory.getLogger(ZooKeeperCoordinatorElection.class);
    private final CuratorFramework client;
    private final LeaderLatch latch;
    private final boolean eligible;
    private final String participantId;
    private final long freshness;
    private final ScheduledExecutorService observer;
    private long generation;
    private boolean connected;
    private boolean closed;
    private MemberEndpoint leader;
    private boolean localLeader;
    private long deadline;

    /** Creates a single member's election and owns its ZooKeeper session until close. */
    @Experimental
    public static final class Provider implements CoordinatorElection.Provider {
        @Override
        public String identifier() {
            return ZooKeeperBackendOptions.NAME;
        }

        @Override
        public CoordinatorElection start(
                String clusterName,
                MemberEndpoint local,
                boolean eligible,
                Map<String, String> options) {
            ZooKeeperBackendOptions.Settings settings =
                    new ZooKeeperBackendOptions.Settings(options);
            String path = settings.path(clusterName);
            if (local == null
                    || local.getHost().isBlank()
                    || local.getPort() < 1
                    || local.getPort() > 65535) {
                throw new IllegalArgumentException(
                        "ZooKeeper election requires an advertised host and port");
            }
            CuratorFrameworkFactory.Builder builder =
                    CuratorFrameworkFactory.builder()
                            .connectString(settings.connect)
                            .sessionTimeoutMs(settings.sessionMillis)
                            .connectionTimeoutMs(settings.connectionMillis)
                            .retryPolicy(new ExponentialBackoffRetry(100, 3))
                            .aclProvider(new ElectionAcl(settings));
            if (settings.authFile != null) {
                try {
                    List<String> lines =
                            Files.readAllLines(Path.of(settings.authFile), StandardCharsets.UTF_8);
                    String credential = lines.size() == 1 ? lines.get(0) : "";
                    int separator = credential.indexOf(':');
                    if (separator <= 0 || separator == credential.length() - 1) {
                        throw new IllegalArgumentException(
                                "ZooKeeper auth-file must contain a single digest user:password");
                    }
                    builder.authorization("digest", credential.getBytes(StandardCharsets.UTF_8));
                } catch (IOException failure) {
                    throw new IllegalArgumentException(
                            "Cannot read ZooKeeper election auth-file", failure);
                }
            }
            return new ZooKeeperCoordinatorElection(
                    builder.build(), path, local, eligible, settings.sessionMillis);
        }
    }

    ZooKeeperCoordinatorElection(
            CuratorFramework client,
            String path,
            MemberEndpoint local,
            boolean eligible,
            int sessionMillis) {
        this.client = client;
        this.eligible = eligible;
        participantId =
                "1:"
                        + UUID.randomUUID()
                        + ":"
                        + Base64.getUrlEncoder()
                                .withoutPadding()
                                .encodeToString(local.getHost().getBytes(StandardCharsets.UTF_8))
                        + ":"
                        + local.getPort();
        latch = new LeaderLatch(client, path, participantId);
        freshness = TimeUnit.MILLISECONDS.toNanos(sessionMillis);
        observer =
                Executors.newSingleThreadScheduledExecutor(
                        task -> {
                            Thread thread = new Thread(task, "seatunnel-zookeeper-election");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            client.getConnectionStateListenable()
                    .addListener((ignored, state) -> connectionChanged(state));
            client.start();
            if (eligible) {
                latch.start();
            }
            observer.scheduleWithFixedDelay(
                    this::refresh,
                    0,
                    Math.min(1000, Math.max(1, sessionMillis / 3)),
                    TimeUnit.MILLISECONDS);
        } catch (Exception failure) {
            close();
            throw new IllegalStateException("Cannot start ZooKeeper election", failure);
        }
    }

    private synchronized void connectionChanged(ConnectionState state) {
        // A read started in an earlier session cannot republish its result after disconnection.
        generation++;
        connected = state == ConnectionState.CONNECTED || state == ConnectionState.RECONNECTED;
        leader = null;
        localLeader = false;
    }

    private void refresh() {
        long epoch;
        synchronized (this) {
            if (closed || !connected) {
                return;
            }
            epoch = generation;
        }
        long started = System.nanoTime();
        try {
            Participant result = latch.getLeader();
            int negotiatedMillis = client.getZookeeperClient().getZooKeeper().getSessionTimeout();
            long validFor = Math.min(freshness, TimeUnit.MILLISECONDS.toNanos(negotiatedMillis));
            MemberEndpoint observed = result.isLeader() ? endpoint(result.getId()) : null;
            synchronized (this) {
                if (!closed && connected && generation == epoch) {
                    leader = observed;
                    localLeader = participantId.equals(result.getId());
                    deadline = started + validFor;
                }
            }
        } catch (Exception failure) {
            synchronized (this) {
                if (generation == epoch) {
                    leader = null;
                    localLeader = false;
                }
            }
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            } else {
                LOG.debug("Cannot read ZooKeeper election", failure);
            }
        }
    }

    private static MemberEndpoint endpoint(String id) {
        String[] fields = id.split(":", -1);
        if (fields.length != 4 || !"1".equals(fields[0])) {
            throw new IllegalArgumentException("Unknown ZooKeeper election record");
        }
        UUID.fromString(fields[1]);
        String host = new String(Base64.getUrlDecoder().decode(fields[2]), StandardCharsets.UTF_8);
        int port = Integer.parseInt(fields[3]);
        if (host.isBlank() || port < 1 || port > 65535) {
            throw new IllegalArgumentException("Invalid ZooKeeper election endpoint");
        }
        return new MemberEndpoint(host, port);
    }

    @Override
    public synchronized MemberEndpoint coordinatorEndpoint() {
        return !closed
                        && connected
                        && client.getZookeeperClient().isConnected()
                        && deadline - System.nanoTime() > 0
                ? leader
                : null;
    }

    @Override
    public synchronized boolean isLocalCoordinator() {
        return eligible && localLeader && coordinatorEndpoint() != null && latch.hasLeadership();
    }

    @Override
    public void close() {
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            leader = null;
            localLeader = false;
        }
        observer.shutdownNow();
        try {
            if (latch.getState() == LeaderLatch.State.STARTED) {
                latch.close();
            }
        } catch (IOException failure) {
            LOG.warn("Cannot release ZooKeeper candidate; its session will be closed", failure);
        } finally {
            client.close();
        }
    }

    private static final class ElectionAcl implements ACLProvider {
        private final List<ACL> acl;

        ElectionAcl(ZooKeeperBackendOptions.Settings settings) {
            if (settings.openAcl) {
                acl = ZooDefs.Ids.OPEN_ACL_UNSAFE;
            } else if (settings.reader == null) {
                acl = ZooDefs.Ids.CREATOR_ALL_ACL;
            } else {
                acl =
                        Arrays.asList(
                                ZooDefs.Ids.CREATOR_ALL_ACL.get(0),
                                new ACL(ZooDefs.Perms.READ, settings.reader));
            }
        }

        @Override
        public List<ACL> getDefaultAcl() {
            return acl;
        }

        @Override
        public List<ACL> getAclForPath(String path) {
            return acl;
        }
    }
}
