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

package org.apache.seatunnel.engine.cluster.etcd;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.cluster.CoordinatorElection;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Base64;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Experimental coordinator election backed by a single etcd v3 key. An eligible member claims the
 * absent key in one transaction and binds it to a server-side lease. A new member at the same
 * endpoint has a distinct incarnation and cannot renew the previous member's lease. Pure workers
 * issue only linearizable reads. A local view expires using monotonic time if polling stops.
 */
@Experimental
public final class EtcdCoordinatorElection implements CoordinatorElection {
    private static final Logger LOG = LoggerFactory.getLogger(EtcdCoordinatorElection.class);
    private static final View UNKNOWN = new View(null, false, 0);
    private final ScheduledExecutorService executor;
    private final EtcdElectionClient client;
    private final int ttl;
    private final boolean eligible;
    private final MemberEndpoint local;
    private final String value;
    private volatile View view = UNKNOWN;
    private volatile boolean closed;
    private String lease;
    private boolean healthy = true;

    private EtcdCoordinatorElection(
            String cluster, MemberEndpoint local, boolean eligible, Map<String, String> options) {
        if (cluster == null
                || cluster.isBlank()
                || local.getHost().isBlank()
                || local.getPort() <= 0
                || local.getPort() > 65535) {
            throw new IllegalArgumentException(
                    "etcd election requires a cluster name and an advertised member endpoint");
        }
        this.ttl = EtcdBackendOptions.leaseTtl(options);
        this.local = local;
        this.eligible = eligible;
        long interval = Math.min(5000, TimeUnit.SECONDS.toMillis(ttl) / 3);
        client =
                new EtcdElectionClient(
                        EtcdBackendOptions.endpoints(options),
                        cluster,
                        (int) Math.min(2000, interval / 2),
                        EtcdBackendOptions.tokenFile(options));
        value =
                EtcdElectionClient.encode(
                        JsonUtils.createObjectNode()
                                .put("incarnation", UUID.randomUUID().toString())
                                .put("host", local.getHost())
                                .put("port", local.getPort())
                                .toString());
        executor =
                Executors.newSingleThreadScheduledExecutor(
                        task -> {
                            Thread thread = new Thread(task, "seatunnel-etcd-coordinator-election");
                            thread.setDaemon(true);
                            return thread;
                        });
        executor.scheduleWithFixedDelay(this::poll, 0, interval, TimeUnit.MILLISECONDS);
    }

    @Override
    public MemberEndpoint coordinatorEndpoint() {
        return currentView().endpoint;
    }

    @Override
    public boolean isLocalCoordinator() {
        return currentView().owner;
    }

    private View currentView() {
        View snapshot = view;
        return !closed && snapshot.endpoint != null && snapshot.validUntil - System.nanoTime() > 0
                ? snapshot
                : UNKNOWN;
    }

    private synchronized void poll() {
        if (closed) {
            return;
        }
        long started = System.nanoTime();
        try {
            JsonNode record = client.leader();
            if (record.isMissingNode()) {
                view = UNKNOWN;
                if (eligible) {
                    // A lost grant or transaction acknowledgement leaves at most a TTL-lived lease.
                    EtcdElectionClient.Lease granted = client.grant(ttl);
                    lease = granted.id;
                    if (client.claim(value, lease)) {
                        publish(local, true, started, Math.min(granted.ttlSeconds, ttl));
                    } else {
                        releaseLease();
                    }
                }
            } else if (lease != null
                    && lease.equals(record.path("lease").asText())
                    && value.equals(record.path("value").asText())) {
                long remaining = client.renew(lease);
                if (remaining <= 0) {
                    view = UNKNOWN;
                    lease = null;
                } else {
                    publish(local, true, started, Math.min(remaining, ttl));
                }
            } else {
                String leaseId = record.path("lease").asText();
                if (leaseId.isEmpty() || "0".equals(leaseId)) {
                    throw new IOException("etcd coordinator record has no lease");
                }
                publish(endpoint(record), false, started, ttl);
                if (lease != null) {
                    releaseLease();
                }
            }
            healthy = true;
        } catch (IOException | RuntimeException failure) {
            view = UNKNOWN;
            client.nextEndpoint();
            if (healthy && !closed) {
                LOG.warn("Cannot observe or renew the etcd coordinator lease", failure);
            }
            healthy = false;
        }
    }

    private static MemberEndpoint endpoint(JsonNode record) throws IOException {
        byte[] payload = Base64.getDecoder().decode(record.path("value").asText());
        JsonNode owner = JsonUtils.readTree(payload);
        if (owner == null
                || !owner.path("incarnation").isTextual()
                || !owner.path("host").isTextual()
                || owner.path("host").asText().isBlank()
                || !owner.path("port").isIntegralNumber()
                || !owner.path("port").canConvertToInt()) {
            throw new IOException("Invalid etcd coordinator record");
        }
        UUID.fromString(owner.get("incarnation").textValue());
        int port = owner.get("port").intValue();
        if (port <= 0 || port > 65535) {
            throw new IOException("Invalid etcd coordinator port");
        }
        return new MemberEndpoint(owner.get("host").textValue(), port);
    }

    private void publish(MemberEndpoint endpoint, boolean owner, long started, long seconds) {
        view = new View(endpoint, owner, started + TimeUnit.SECONDS.toNanos(seconds));
    }

    private void releaseLease() {
        String owned = lease;
        lease = null;
        try {
            client.revoke(owned);
        } catch (IOException failure) {
            LOG.debug("The released etcd lease will expire on its server", failure);
        }
    }

    @Override
    public void close() {
        closed = true;
        executor.shutdownNow();
        synchronized (this) {
            view = UNKNOWN;
            if (lease != null) {
                try {
                    // After a failed poll the next configured endpoint has not yet been verified.
                    client.leader();
                    releaseLease();
                } catch (IOException | RuntimeException failure) {
                    lease = null;
                    LOG.debug("Could not revoke the etcd lease during shutdown", failure);
                }
            }
        }
    }

    private static final class View {
        private final MemberEndpoint endpoint;
        private final boolean owner;
        private final long validUntil;

        private View(MemberEndpoint endpoint, boolean owner, long validUntil) {
            this.endpoint = endpoint;
            this.owner = owner;
            this.validUntil = validUntil;
        }
    }

    /** Discovers the experimental etcd election through the engine's cluster SPI. */
    @Experimental
    public static final class Provider implements CoordinatorElection.Provider {
        @Override
        public String identifier() {
            return EtcdBackendOptions.IDENTIFIER;
        }

        @Override
        public CoordinatorElection start(
                String clusterName,
                MemberEndpoint local,
                boolean eligible,
                Map<String, String> options) {
            return new EtcdCoordinatorElection(clusterName, local, eligible, options);
        }
    }
}
