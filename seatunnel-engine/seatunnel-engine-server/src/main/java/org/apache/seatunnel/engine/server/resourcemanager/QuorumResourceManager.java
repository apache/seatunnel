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

package org.apache.seatunnel.engine.server.resourcemanager;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.membership.WorkerMember;
import org.apache.seatunnel.engine.cluster.membership.WorkerMembership;
import org.apache.seatunnel.engine.cluster.membership.WorkerMembershipListener;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.server.DedicatedWorkerConfig;
import org.apache.seatunnel.engine.common.config.server.ResolvedWorkerPlan;
import org.apache.seatunnel.engine.common.config.server.WorkerMode;
import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;
import org.apache.seatunnel.engine.rpc.GrpcRpcClient;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.DedicatedWorkerAttributes;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.DedicatedWorkerResources;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.DedicatedWorkerRuntime;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.DedicatedWorkerTakeover;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.WorkerAgent;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.WorkerProcessInfo;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.rpc.GrpcWorkerAgent;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.rpc.HostWorkerAgentRegistry;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.SyncWorkerProfileOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceID;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.rpc.WorkerRpcTransport;

import com.hazelcast.cluster.Address;
import lombok.extern.slf4j.Slf4j;

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Resource manager of a coordinator that runs without Hazelcast.
 *
 * <p>Workers are taken from the control plane's {@link WorkerMembership} instead of a Hazelcast
 * member view, and every worker call goes through the {@link WorkerRpcTransport} the coordinator
 * was assembled with. Slot allocation itself is the shared code: the worker address stored in a
 * slot profile is its engine RPC endpoint, which the transport knows how to reach.
 *
 * <p>Registration is driven by membership events. On a worker join the coordinator asks the worker
 * for its slot profile; on a leave the stale profile is dropped so it cannot be scheduled again.
 */
@Experimental
@Slf4j
public final class QuorumResourceManager extends AbstractResourceManager {

    /** Interval at which each job's driver observes child exits reported by the agents. */
    private static final long PROCESS_POLL_INTERVAL_MILLIS = 1_000L;

    /** How long a recovered job waits for agents to report the workers they still run. */
    private static final long TAKEOVER_GRACE_MILLIS = 15_000L;

    private static final long TAKEOVER_POLL_INTERVAL_MILLIS = 500L;

    private final WorkerMembership membership;
    private final HostWorkerAgentRegistry agents = new HostWorkerAgentRegistry();
    private final Map<Long, DedicatedWorkerResources<ResourceID>> dedicatedJobs =
            new ConcurrentHashMap<>();

    /** Null in shared mode and on a control plane without process agents. */
    private final DedicatedWorkerRuntime dedicatedRuntime;

    private final GrpcRpcClient workerClient;
    private final LongSupplier generation;
    private final Supplier<String> masterAddress;

    private final WorkerMembershipListener membershipListener =
            new WorkerMembershipListener() {
                @Override
                public void onWorkerJoined(WorkerMember member) {
                    register(member);
                }

                @Override
                public void onWorkerLeft(WorkerMember member, String reason) {
                    WorkerProfile removed =
                            getRegisterWorker().remove(address(member.getAddress()));
                    if (removed != null
                            && DedicatedWorkerAttributes.isAgent(removed.getAttributes())) {
                        unregisterAgent(address(member.getAddress()));
                    }
                    log.info(
                            "Worker {} left the quorum control plane: {}",
                            member.getWorkerId(),
                            reason);
                }
            };

    /**
     * Creates an uninitialized manager.
     *
     * <p>The manager has no Hazelcast node engine; the membership and the transport are the whole
     * of its control-plane view.
     *
     * @param engineConfig engine configuration that selects the allocation strategy
     * @param membership workers the control plane currently considers alive
     * @param workerRpcTransport transport that reaches those workers
     */
    public QuorumResourceManager(
            EngineConfig engineConfig,
            WorkerMembership membership,
            WorkerRpcTransport workerRpcTransport) {
        this(engineConfig, membership, workerRpcTransport, null, null, null);
    }

    /**
     * Creates a manager that can also provision per-job workers in dedicated mode.
     *
     * <p>The manager owns the cluster-wide host ledger and the registry of agents. A job receives
     * only a driver factory bound to its own id, so it cannot launch on a host the coordinator does
     * not know or read another job's workers.
     *
     * @param engineConfig engine configuration that selects the allocation strategy and mode
     * @param membership workers the control plane currently considers alive
     * @param workerRpcTransport transport that reaches those workers
     * @param workerClient client used to call the agents; required in dedicated mode
     * @param generation supplies the coordinator generation stamped on agent calls
     * @param masterAddress supplies the coordinator endpoint reported to a driver
     */
    public QuorumResourceManager(
            EngineConfig engineConfig,
            WorkerMembership membership,
            WorkerRpcTransport workerRpcTransport,
            GrpcRpcClient workerClient,
            LongSupplier generation,
            Supplier<String> masterAddress) {
        super(null, engineConfig);
        this.membership = Objects.requireNonNull(membership, "membership");
        setWorkerRpcTransport(Objects.requireNonNull(workerRpcTransport, "workerRpcTransport"));
        this.workerClient = workerClient;
        this.generation = generation;
        this.masterAddress = masterAddress;
        if (engineConfig.getWorkerMode() == WorkerMode.DEDICATED) {
            if (workerClient == null || generation == null) {
                throw new IllegalStateException(
                        "worker-mode=dedicated needs a worker agent transport; the quorum "
                                + "controller must assemble this manager with its worker client");
            }
            DedicatedWorkerConfig config = engineConfig.getDedicatedWorkerConfig();
            this.dedicatedRuntime =
                    new DedicatedWorkerRuntime(agents, config, PROCESS_POLL_INTERVAL_MILLIS);
        } else {
            this.dedicatedRuntime = null;
        }
    }

    /** @return whether this manager provisions per-job workers */
    public boolean isDedicatedMode() {
        return dedicatedRuntime != null;
    }

    @Override
    public synchronized void init() {
        for (WorkerMember member : membership.members()) {
            register(member);
        }
        membership.addListener(membershipListener);
    }

    @Override
    protected void closeResourceManager() {
        membership.removeListener(membershipListener);
    }

    @Override
    protected boolean isWorkerAlive(Address address) {
        for (WorkerMember member : membership.members()) {
            if (address(member.getAddress()).equals(address)) {
                return true;
            }
        }
        return false;
    }

    private void register(WorkerMember member) {
        Address address = address(member.getAddress());
        try {
            WorkerProfile profile =
                    (WorkerProfile) sendToMember(new SyncWorkerProfileOperation(), address).join();
            if (profile == null) {
                log.warn(
                        "Worker {} at {} answered the profile request with no slot profile",
                        member.getWorkerId(),
                        member.getAddress());
                return;
            }
            getRegisterWorker().put(address, profile);
            registerAgent(member, profile);
            log.info(
                    "Registered worker {} at {} with {} slot(s)",
                    member.getWorkerId(),
                    profile.getAddress(),
                    profile.getAssignedSlots() == null ? 0 : profile.getAssignedSlots().length);
        } catch (RuntimeException e) {
            log.error(
                    "Could not read the slot profile of worker {} at {}: {}",
                    member.getWorkerId(),
                    member.getAddress(),
                    e.getMessage(),
                    e);
        }
    }

    /**
     * Prepares, but does not wait for, the workers of one dedicated job.
     *
     * <p>The caller awaits registration before scheduling tasks and must call {@link
     * #closeDedicatedJob(long)} when the job ends.
     *
     * @param jobId job to provision for
     * @param plan resolved plan, persisted with the job
     * @param eligibleHosts hosts allowed by the job's tag filter, or null/empty for every host
     * @param takeover whether to claim workers a previous coordinator launched
     * @return the job's resource lifecycle
     * @throws IllegalStateException when the manager is not in dedicated mode or the job is
     *     prepared
     */
    public DedicatedWorkerResources<ResourceID> prepareDedicatedJob(
            long jobId,
            ResolvedWorkerPlan plan,
            Collection<String> eligibleHosts,
            boolean takeover) {
        if (dedicatedRuntime == null) {
            throw new IllegalStateException(
                    "Dedicated workers are not enabled; worker-mode is shared");
        }
        if (dedicatedJobs.containsKey(jobId)) {
            return dedicatedJobs.get(jobId);
        }
        DedicatedWorkerResources<ResourceID> resources =
                new DedicatedWorkerResources<>(
                        jobId,
                        dedicatedRuntime.getConfig(),
                        dedicatedRuntime.getAllocator(),
                        dedicatedRuntime.driverFactory(),
                        masterAddress,
                        () -> registeredWorkerCount(jobId));
        try {
            resources.prepare(
                    plan,
                    eligibleHosts,
                    takeover
                            ? (driver, expected, specification) ->
                                    claimExistingWorkers(jobId, driver, expected, specification)
                            : null);
        } catch (RuntimeException e) {
            closeQuietly(resources);
            throw e;
        }
        enableDedicatedWorkerWait(
                jobId,
                resources.getWaitQueue(),
                dedicatedRuntime.getConfig().getStartupTimeoutMillis());
        DedicatedWorkerResources<ResourceID> existing = dedicatedJobs.putIfAbsent(jobId, resources);
        if (existing != null) {
            closeQuietly(resources);
            return existing;
        }
        log.info(
                "Prepared {} dedicated worker(s) for job {} ({} slots each)",
                plan.getWorkerCount(),
                jobId,
                plan.getWorkerSpecification().getSlots());
        return resources;
    }

    /**
     * Stops the workers of a finished job and removes its ownership filter.
     *
     * <p>Called only when the job reached a terminal state, so a coordinator change does not
     * reclaim workers that the next coordinator will take over.
     *
     * @param jobId finished job
     */
    public void closeDedicatedJob(long jobId) {
        DedicatedWorkerResources<ResourceID> resources = dedicatedJobs.remove(jobId);
        clearDedicatedJob(jobId);
        if (resources != null) {
            try {
                resources.close();
            } catch (Exception e) {
                log.warn("Failed to reclaim the dedicated workers of job {}", jobId, e);
            }
        }
    }

    /**
     * Counts the registered child workers of one job.
     *
     * <p>Registration is the coordinator's proof that a child joined the cluster; the driver's
     * ledger alone cannot distinguish a launched JVM from a registered worker.
     *
     * @param jobId job whose workers are counted
     * @return registered child workers owned by that job
     */
    public int registeredWorkerCount(long jobId) {
        int count = 0;
        for (WorkerProfile profile : getRegisterWorker().values()) {
            if (DedicatedWorkerAttributes.ownerJobId(profile.getAttributes()) == jobId) {
                count++;
            }
        }
        return count;
    }

    private void registerAgent(WorkerMember member, WorkerProfile profile) {
        if (dedicatedRuntime == null
                || !DedicatedWorkerAttributes.isAgent(profile.getAttributes())) {
            return;
        }
        String hostId = profile.getAddress().getHost();
        int capacity = DedicatedWorkerAttributes.hostCapacityMb(profile.getAttributes());
        DedicatedWorkerConfig config = dedicatedRuntime.getConfig();
        if (capacity <= 0) {
            capacity = config.getDefaultMemoryMb();
        }
        if (config.getMaxMemoryMbPerHost() != null) {
            capacity = Math.min(capacity, config.getMaxMemoryMbPerHost());
        }
        GrpcWorkerAgent agent =
                new GrpcWorkerAgent(hostId, member.getAddress(), workerClient, generation);
        agents.register(hostId, agent);
        dedicatedRuntime.registerHost(hostId, capacity);
        log.info(
                "Worker agent {} at {} can place {} MiB of dedicated workers",
                member.getWorkerId(),
                member.getAddress(),
                capacity);
    }

    private void unregisterAgent(Address address) {
        if (dedicatedRuntime == null) {
            return;
        }
        String hostId = address.getHost();
        agents.unregister(hostId);
        int released = dedicatedRuntime.unregisterHost(hostId);
        log.info(
                "Worker agent on {} left the control plane; {} reservation(s) released",
                hostId,
                released);
    }

    private int claimExistingWorkers(
            long jobId,
            ResourceManagerDriver<ResourceID> driver,
            int expectedWorkers,
            WorkerSpecification specification) {
        DedicatedWorkerTakeover<ResourceID> takeover =
                new DedicatedWorkerTakeover<>(
                        jobId,
                        "job " + jobId,
                        TAKEOVER_GRACE_MILLIS,
                        TAKEOVER_POLL_INTERVAL_MILLIS);
        DedicatedWorkerTakeover.Result<ResourceID> result =
                takeover.takeOver(
                        driver,
                        () -> reportWorkers(jobId),
                        expectedWorkers,
                        dedicatedRuntime.getAllocator(),
                        specification);
        log.info(
                "Recovered job {}: {} dedicated worker(s) adopted from the previous coordinator, {} "
                        + "to launch",
                jobId,
                result.getAdopted().size(),
                result.getMissing());
        return result.getMissing();
    }

    /**
     * Collects the children the agents still report for one job.
     *
     * <p>A listed process may be launching or running; both count, so a coordinator change cannot
     * duplicate a JVM that was still starting when the previous coordinator stopped.
     */
    private Map<String, List<ResourceID>> reportWorkers(long jobId) {
        Map<String, List<ResourceID>> report = new LinkedHashMap<>();
        for (String hostId : agents.hosts()) {
            List<WorkerProcessInfo> processes = agentProcesses(hostId);
            if (processes == null) {
                continue;
            }
            List<ResourceID> workers = new ArrayList<>();
            for (WorkerProcessInfo process : processes) {
                if (process.getOwnerJobId() == jobId) {
                    workers.add(new ResourceID(process.getResourceId()));
                }
            }
            if (!workers.isEmpty()) {
                report.put(hostId, workers);
            }
        }
        return report;
    }

    private List<WorkerProcessInfo> agentProcesses(String hostId) {
        WorkerAgent agent = agents.agentFor(hostId).orElse(null);
        if (agent == null) {
            return null;
        }
        try {
            return agent.processes();
        } catch (RuntimeException e) {
            log.warn("Cannot list the dedicated workers on {}: {}", hostId, e.getMessage());
            return null;
        }
    }

    private static void closeQuietly(DedicatedWorkerResources<ResourceID> resources) {
        try {
            resources.close();
        } catch (Exception ignored) {
            // The caller reports the failure that made preparation impossible.
        }
    }

    /**
     * Parses the {@code host:port} address a worker registered with.
     *
     * <p>The port is the worker's engine RPC port, which is what the coordinator calls; the
     * Hazelcast address type is reused only as a host/port pair that slot profiles already carry.
     *
     * @param workerAddress address reported by the membership
     * @return address the transport can reach
     */
    private static Address address(String workerAddress) {
        int separator = workerAddress.lastIndexOf(':');
        if (separator <= 0 || separator == workerAddress.length() - 1) {
            throw new IllegalArgumentException(
                    "Worker address must be host:port, but was '" + workerAddress + "'");
        }
        String host = workerAddress.substring(0, separator);
        int port = Integer.parseInt(workerAddress.substring(separator + 1));
        try {
            return new Address(host, port);
        } catch (UnknownHostException e) {
            throw new IllegalArgumentException(
                    "Worker address '" + workerAddress + "' cannot be resolved", e);
        }
    }
}
