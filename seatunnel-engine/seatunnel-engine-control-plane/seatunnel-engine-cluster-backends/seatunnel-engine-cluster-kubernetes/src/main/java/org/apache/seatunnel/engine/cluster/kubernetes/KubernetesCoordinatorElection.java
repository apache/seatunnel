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

package org.apache.seatunnel.engine.cluster.kubernetes;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.CoordinatorElection;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.kubernetes.client.openapi.ApiClient;
import io.kubernetes.client.openapi.ApiException;
import io.kubernetes.client.openapi.apis.CoordinationV1Api;
import io.kubernetes.client.openapi.models.V1Lease;
import io.kubernetes.client.openapi.models.V1LeaseSpec;
import io.kubernetes.client.openapi.models.V1ObjectMeta;
import io.kubernetes.client.util.Config;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Elects a coordinator using one coordination.k8s.io/v1 Lease. Each member incarnation gets its own
 * holder identity, even when a pod restarts at the same address. Only master-capable members write
 * the Lease. All nodes publish a locally cached view for RPC callers.
 *
 * <p>Expiry is measured from the last observed renewal using a monotonic local clock. API server
 * timestamps are compared for change only. Updates use the resourceVersion returned by GET so that
 * a delayed writer cannot replace a newer holder's Lease.
 */
@Experimental
public final class KubernetesCoordinatorElection implements CoordinatorElection {
    private static final Logger LOG = LoggerFactory.getLogger(KubernetesCoordinatorElection.class);
    static final String HOST = "seatunnel.apache.org/coordinator-host";
    static final String PORT = "seatunnel.apache.org/coordinator-port";
    static final int LEASE_SECONDS = 15;
    private static final long RENEW_DEADLINE = TimeUnit.SECONDS.toNanos(10);

    private final CoordinationV1Api api;
    private final String namespace;
    private final String name;
    private final MemberEndpoint local;
    private final boolean eligible;
    private final String identity = UUID.randomUUID().toString();
    private final LongSupplier clock;
    private final ScheduledExecutorService executor;
    // Only the polling thread mutates the observation. RPC threads read the published snapshot.
    private String observedUid;
    private String observedHolder;
    private OffsetDateTime observedRenewal;
    private long observedAt;
    private volatile View view = View.EMPTY;
    private volatile boolean closed;

    KubernetesCoordinatorElection(
            CoordinationV1Api api,
            String namespace,
            String name,
            MemberEndpoint local,
            boolean eligible,
            LongSupplier clock) {
        this.api = api;
        this.namespace = namespace;
        this.name = name;
        this.local = local;
        this.eligible = eligible;
        this.clock = clock;
        this.executor =
                Executors.newSingleThreadScheduledExecutor(
                        task -> {
                            Thread thread = new Thread(task, "seatunnel-lease-" + name);
                            thread.setDaemon(true);
                            return thread;
                        });
    }

    /** Active and standby masters contend for the same Lease, while workers only read it. */
    @Experimental
    public static final class Provider implements CoordinatorElection.Provider {
        @Override
        public String identifier() {
            return KubernetesBackendOptions.IDENTIFIER;
        }

        @Override
        public CoordinatorElection start(
                String clusterName,
                MemberEndpoint local,
                boolean eligible,
                Map<String, String> options) {
            try {
                String filename = options.get(KubernetesBackendOptions.KUBECONFIG.key());
                ApiClient client =
                        filename == null ? Config.defaultClient() : Config.fromConfig(filename);
                client.setConnectTimeout(2000);
                client.setReadTimeout(3000);
                client.setWriteTimeout(3000);
                String namespace = options.get(KubernetesBackendOptions.NAMESPACE.key());
                if (namespace == null) {
                    Path mounted =
                            Path.of("/var/run/secrets/kubernetes.io/serviceaccount/namespace");
                    namespace =
                            Files.isRegularFile(mounted)
                                    ? Files.readString(mounted).trim()
                                    : "default";
                }
                String name =
                        options.getOrDefault(
                                KubernetesBackendOptions.LEASE_NAME.key(),
                                "seatunnel-"
                                        + UUID.nameUUIDFromBytes(
                                                clusterName.getBytes(StandardCharsets.UTF_8)));
                KubernetesCoordinatorElection election =
                        new KubernetesCoordinatorElection(
                                new CoordinationV1Api(client),
                                namespace,
                                name,
                                local,
                                eligible,
                                System::nanoTime);
                election.executor.scheduleWithFixedDelay(election::poll, 0, 2, TimeUnit.SECONDS);
                return election;
            } catch (IOException failure) {
                throw new IllegalArgumentException(
                        "Cannot configure the Kubernetes Lease client", failure);
            }
        }
    }

    private static final class View {
        static final View EMPTY = new View(null, false, 0);
        final MemberEndpoint endpoint;
        final boolean local;
        final long deadline;

        View(MemberEndpoint endpoint, boolean local, long deadline) {
            this.endpoint = endpoint;
            this.local = local;
            this.deadline = deadline;
        }
    }

    @Override
    public MemberEndpoint coordinatorEndpoint() {
        View current = view;
        return !closed && current.endpoint != null && current.deadline - clock.getAsLong() > 0
                ? current.endpoint
                : null;
    }

    @Override
    public boolean isLocalCoordinator() {
        View current = view;
        return !closed && current.local && current.deadline - clock.getAsLong() > 0;
    }

    void poll() {
        if (closed) {
            return;
        }
        long now = clock.getAsLong();
        try {
            V1Lease record;
            try {
                record = api.readNamespacedLease(name, namespace, null);
            } catch (ApiException failure) {
                if (failure.getCode() != 404) {
                    throw failure;
                }
                view = View.EMPTY;
                observedUid = null;
                if (!eligible) {
                    return;
                }
                V1Lease fresh =
                        new V1Lease().metadata(new V1ObjectMeta().name(name).namespace(namespace));
                write(fresh, now, true);
                return;
            }
            V1LeaseSpec spec = record.getSpec();
            String holder = spec == null ? null : spec.getHolderIdentity();
            String uid = record.getMetadata().getUid();
            OffsetDateTime renewal = spec == null ? null : spec.getRenewTime();
            if (!Objects.equals(observedUid, uid)
                    || !Objects.equals(observedHolder, holder)
                    || !Objects.equals(observedRenewal, renewal)) {
                observedUid = uid;
                observedHolder = holder;
                observedRenewal = renewal;
                observedAt = now;
            }
            if (!identity.equals(holder)) {
                Integer seconds = spec == null ? null : spec.getLeaseDurationSeconds();
                long validity =
                        TimeUnit.SECONDS.toNanos(
                                seconds != null && seconds > 0 ? seconds : LEASE_SECONDS);
                boolean held = holder != null && !holder.isEmpty() && now - observedAt < validity;
                if (held) {
                    view = new View(endpoint(record), false, observedAt + validity);
                    return;
                }
                view = View.EMPTY;
            }
            if (eligible) {
                write(record, now, false);
            }
        } catch (ApiException failure) {
            if (failure.getCode() == 409 || failure.getCode() == 404) {
                view = View.EMPTY;
            } else {
                LOG.warn(
                        "Cannot observe or renew Kubernetes Lease {}/{} (HTTP {})",
                        namespace,
                        name,
                        failure.getCode());
            }
        } catch (RuntimeException failure) {
            LOG.warn("Cannot process Kubernetes Lease {}/{}", namespace, name, failure);
        }
    }

    private static MemberEndpoint endpoint(V1Lease lease) {
        Map<String, String> annotations = lease.getMetadata().getAnnotations();
        if (annotations == null || annotations.get(HOST) == null || annotations.get(PORT) == null) {
            return null;
        }
        String host = annotations.get(HOST);
        try {
            int port = Integer.parseInt(annotations.get(PORT));
            return host.isBlank() || port < 1 || port > 65535
                    ? null
                    : new MemberEndpoint(host, port);
        } catch (NumberFormatException malformedPort) {
            return null;
        }
    }

    private void write(V1Lease record, long requestStarted, boolean create) throws ApiException {
        if (closed) {
            return;
        }
        V1LeaseSpec spec = record.getSpec() == null ? new V1LeaseSpec() : record.getSpec();
        OffsetDateTime now = OffsetDateTime.now(ZoneOffset.UTC);
        if (!identity.equals(spec.getHolderIdentity())) {
            int transitions = spec.getLeaseTransitions() == null ? 0 : spec.getLeaseTransitions();
            spec.acquireTime(now)
                    .leaseTransitions(
                            spec.getHolderIdentity() == null || spec.getHolderIdentity().isEmpty()
                                    ? transitions
                                    : transitions + 1);
        }
        spec.holderIdentity(identity).renewTime(now).leaseDurationSeconds(LEASE_SECONDS);
        record.spec(spec);
        record.getMetadata()
                .putAnnotationsItem(HOST, local.getHost())
                .putAnnotationsItem(PORT, String.valueOf(local.getPort()));
        if (create) {
            api.createNamespacedLease(namespace, record, null, null, null, null);
        } else {
            api.replaceNamespacedLease(name, namespace, record, null, null, null, null);
        }
        view = new View(local, true, requestStarted + RENEW_DEADLINE);
    }

    /** Stop renewal. The last written Lease expires normally, including after an unclean stop. */
    @Override
    public void close() {
        closed = true;
        view = View.EMPTY;
        executor.shutdownNow();
        api.getApiClient().getHttpClient().dispatcher().cancelAll();
        api.getApiClient().getHttpClient().connectionPool().evictAll();
        api.getApiClient().getHttpClient().dispatcher().executorService().shutdown();
    }
}
