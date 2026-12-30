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

package org.apache.seatunnel.engine.e2e;

import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerFactory;
import org.apache.seatunnel.engine.server.resourcemanager.StandaloneResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ReleaseSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.config.NetworkConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.serialization.impl.HeapData;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/** A separate-JVM test node for run-process-slot-failover.sh. Its control port is loopback only. */
public final class ProcessSlotFailoverProbe {
    private static final long JOB = 91L;
    // The probe runs one job across multiple Master JVMs. A takeover keeps its original run.
    private static final JobRunIdentity RUN = new JobRunIdentity(1L, new UUID(0L, JOB));
    private static final int PORT = 5801;
    private static final int CONTROL_PORT = 18080;

    private final boolean worker;
    private final HazelcastInstanceImpl instance;
    private final NodeEngine node;
    private final SeaTunnelServer server;
    private final ReleaseGate gate;

    private ProcessSlotFailoverProbe(String role, SeaTunnelConfig config) {
        worker = role.equals("worker");
        gate = new ReleaseGate();
        instance =
                worker
                        ? SeaTunnelServerStarter.createWorkerHazelcastInstance(config)
                        : SeaTunnelServerStarter.createMasterHazelcastInstance(config, gate);
        node = instance.node.getNodeEngine();
        server = node.getService(SeaTunnelServer.SERVICE_NAME);
    }

    public static void main(String[] args) throws Exception {
        if (args[0].equals("serve-runtime")) {
            serveRuntime(Path.of(args[1]), Integer.parseInt(args[2]));
            return;
        }
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(args[1]);
        NetworkConfig network = config.getHazelcastConfig().getNetworkConfig();
        network.setPort(PORT).setPortAutoIncrement(false);
        network.setPublicAddress(args[2] + ":" + PORT);
        JoinConfig join = network.getJoin();
        join.getAutoDetectionConfig().setEnabled(false);
        join.getMulticastConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(true);
        for (String member : args[3].split(",")) {
            join.getTcpIpConfig().addMember(member + ":" + PORT);
        }
        EngineConfig engine = config.getEngineConfig();
        engine.getHttpConfig().setEnabled(false);
        engine.getSlotServiceConfig().setSlotNum(1);
        engine.getSlotServiceConfig().setDynamicSlot(false);
        engine.setJobProcessLimit(args[0].equals("worker") ? 1 : 0);

        ProcessSlotFailoverProbe probe = new ProcessSlotFailoverProbe(args[0], config);
        HttpServer control = HttpServer.create(new InetSocketAddress("127.0.0.1", CONTROL_PORT), 0);
        control.createContext("/", probe::handle);
        control.setExecutor(Executors.newFixedThreadPool(2));
        control.start();
    }

    private static void serveRuntime(Path archive, int port) throws IOException {
        long length = Files.size(archive);
        HttpServer transfer = HttpServer.create(new InetSocketAddress(port), 0);
        transfer.setExecutor(Executors.newFixedThreadPool(4));
        transfer.createContext(
                "/runtime.tar",
                exchange -> {
                    try {
                        switch (exchange.getRequestMethod()) {
                            case "HEAD":
                                exchange.getResponseHeaders()
                                        .set("Content-Length", Long.toString(length));
                                exchange.sendResponseHeaders(200, -1);
                                break;
                            case "GET":
                                exchange.sendResponseHeaders(200, length);
                                Files.copy(archive, exchange.getResponseBody());
                                break;
                            default:
                                exchange.sendResponseHeaders(405, -1);
                        }
                    } finally {
                        exchange.close();
                    }
                });
        transfer.start();
    }

    private void handle(HttpExchange exchange) throws IOException {
        try {
            String payload =
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            respond(
                    exchange,
                    200,
                    command(
                            exchange.getRequestURI().getPath(),
                            exchange.getRequestURI().getQuery(),
                            payload));
        } catch (Exception failure) {
            failure.printStackTrace(System.err);
            respond(exchange, 500, failure.toString());
        } finally {
            exchange.close();
        }
    }

    private String command(String path, String query, String input) throws Exception {
        switch (path) {
            case "/state":
                boolean active =
                        !worker
                                && node.getThisAddress().equals(node.getMasterAddress())
                                && server.getCoordinatorService().isCoordinatorActive();
                return active
                        + "|"
                        + instance.getCluster().getMembers().size()
                        + "|"
                        + node.getLocalMember().getUuid()
                        + "|"
                        + node.getThisAddress();
            case "/available":
                return Integer.toString(
                        manager().getUnassignedSlots(Collections.emptyMap()).size());
            case "/allocate":
                SlotProfile slot =
                        manager()
                                .applyResource(
                                        JOB, new ResourceProfile(), Collections.emptyMap(), RUN)
                                .get(25, TimeUnit.SECONDS);
                if (slot == null) {
                    throw new IllegalStateException("Expected a fixed process slot");
                }
                return encode(slot);
            case "/slot":
                SlotProfile profile = decode(input);
                boolean present =
                        worker
                                ? server.getSlotService().isSlotAssigned(profile.getSequence())
                                : manager().slotActiveCheck(profile);
                return profile.getSlotID()
                        + "|"
                        + profile.getOwnerJobID()
                        + "|"
                        + profile.getSequence()
                        + "|"
                        + present;
            case "/consume":
                server.getSlotService().getSlotContext(decode(input));
                return "consumed";
            case "/hold-release":
                gate.arm(Long.parseLong(query));
                manager().releaseResource(JOB, decode(input)).whenComplete(gate::completed);
                return "started";
            case "/fault":
                return gate.outcome + "|" + gate.retries.get();
            case "/operation":
                return gate.operation;
            case "/replay":
                ReleaseSlotOperation old = decode(input);
                Address address =
                        instance.getCluster().getMembers().stream()
                                .filter(member -> member.isLiteMember())
                                .findFirst()
                                .orElseThrow()
                                .getAddress();
                NodeEngineUtil.sendOperationToMemberNode(node, old, address)
                        .get(20, TimeUnit.SECONDS);
                return "delivered";
            case "/release":
                manager().releaseResource(JOB, decode(input)).get(20, TimeUnit.SECONDS);
                return "released";
            default:
                throw new IllegalArgumentException("Unknown probe command " + path);
        }
    }

    private ResourceManager manager() {
        return server.getCoordinatorService().getResourceManager();
    }

    private String encode(Object value) {
        return Base64.getEncoder().encodeToString(node.toData(value).toByteArray());
    }

    private <T> T decode(String encoded) {
        return node.toObject(new HeapData(Base64.getDecoder().decode(encoded)));
    }

    private static void respond(HttpExchange exchange, int status, String message)
            throws IOException {
        byte[] data = message.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, data.length);
        exchange.getResponseBody().write(data);
    }

    /** Holds the original release at dispatch and applies a real deadline to its pending reply. */
    private final class ReleaseGate extends ResourceManagerFactory {
        private final AtomicInteger retries = new AtomicInteger();
        private volatile long timeoutMillis;
        private volatile String operation;
        private volatile String outcome = "unarmed";

        private void arm(long timeout) {
            if (timeoutMillis != 0 || timeout <= 0) {
                throw new IllegalStateException("Expected the first positive release deadline");
            }
            timeoutMillis = timeout;
        }

        @Override
        public ResourceManager createResourceManager(NodeEngine engine, EngineConfig config) {
            return new StandaloneResourceManager(engine, config) {
                @Override
                public void onWorkerHeartbeat(WorkerProfile profile) {
                    if (operation == null) {
                        super.onWorkerHeartbeat(profile);
                    } else {
                        // Keep the slot view current while closing the window for a retry.
                        heartbeat(profile);
                    }
                }

                @Override
                protected <E> CompletableFuture<E> sendToMember(Operation request, Address target) {
                    if (timeoutMillis == 0 || !(request instanceof ReleaseSlotOperation)) {
                        return super.sendToMember(request, target);
                    }
                    CompletableFuture<E> held = new CompletableFuture<>();
                    synchronized (ReleaseGate.this) {
                        if (operation == null) {
                            outcome = "in-flight";
                            operation = encode(request);
                        } else {
                            retries.incrementAndGet();
                        }
                    }
                    held.orTimeout(timeoutMillis, TimeUnit.MILLISECONDS);
                    return held;
                }
            };
        }

        private void completed(Void ignored, Throwable failure) {
            while (failure instanceof CompletionException) {
                failure = failure.getCause();
            }
            outcome = failure instanceof TimeoutException ? "timed-out" : "unexpected";
        }
    }
}
