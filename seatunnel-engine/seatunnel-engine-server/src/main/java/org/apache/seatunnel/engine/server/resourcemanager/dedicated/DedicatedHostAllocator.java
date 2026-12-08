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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated;

import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;

import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Cluster-wide ledger for placing dedicated workers on hosts.
 *
 * <p>Each job owns its own resource driver, so placing workers per job would race when several jobs
 * prepare resources concurrently. This allocator is the single place that reserves host capacity
 * across jobs, including workers that were decided but have not registered yet. That pending
 * reservation is what keeps concurrent submissions from oversubscribing a host.
 *
 * <p>Placement follows the 5.0.0 design: prefer a host running the fewest workers of this job, so
 * the first workers spread across hosts; break ties by the least total dedicated memory already
 * placed there. Spreading is a preference, not a hard constraint: when hosts run out, additional
 * workers are stacked evenly.
 *
 * <p>All methods are thread-safe. Reservations are released by their id or by job; callers must
 * always release a reservation, whether the launch succeeded or failed.
 */
public final class DedicatedHostAllocator {

    private final Object lock = new Object();
    private final Map<String, Integer> hostCapacities = new LinkedHashMap<>();
    private final Map<String, Reservation> reservations = new LinkedHashMap<>();

    /**
     * Registers or updates the dedicated-worker memory capacity of one host.
     *
     * @param hostId stable host identity, normally the agent's host address
     * @param maxMemoryMb positive memory available to dedicated workers on that host
     * @throws IllegalArgumentException when the host id is empty or the capacity is nonpositive
     */
    public void registerHost(String hostId, int maxMemoryMb) {
        validateHostId(hostId);
        if (maxMemoryMb <= 0) {
            throw new IllegalArgumentException("Host capacity must be positive");
        }
        synchronized (lock) {
            hostCapacities.put(hostId, maxMemoryMb);
        }
    }

    /**
     * Removes a host and every reservation placed on it.
     *
     * @param hostId host identity
     * @return number of reservations removed
     */
    public int unregisterHost(String hostId) {
        validateHostId(hostId);
        synchronized (lock) {
            Integer removed = hostCapacities.remove(hostId);
            if (removed == null) {
                return 0;
            }
            int count = 0;
            java.util.Iterator<Reservation> iterator = reservations.values().iterator();
            while (iterator.hasNext()) {
                if (iterator.next().getHostId().equals(hostId)) {
                    iterator.remove();
                    count++;
                }
            }
            return count;
        }
    }

    /**
     * Reserves capacity for one worker of a job and chooses its host.
     *
     * @param jobId job that will own the worker
     * @param specification resource envelope of the worker
     * @param eligibleHosts hosts that passed tag filtering, or null/empty for every registered host
     * @return the reservation, or {@code null} when no eligible host has enough memory
     */
    public Reservation reserve(
            long jobId, WorkerSpecification specification, Collection<String> eligibleHosts) {
        if (jobId <= 0) {
            throw new IllegalArgumentException("jobId must be positive");
        }
        Objects.requireNonNull(specification, "specification");
        synchronized (lock) {
            Set<String> candidates = new LinkedHashSet<>(hostCapacities.keySet());
            if (eligibleHosts != null && !eligibleHosts.isEmpty()) {
                candidates.retainAll(eligibleHosts);
            }
            String bestHost = null;
            for (String hostId : candidates) {
                int capacity = hostCapacities.get(hostId);
                if (usedMemoryMb(hostId) + specification.getMemoryMb() > capacity) {
                    continue;
                }
                if (bestHost == null || preferred(hostId, bestHost, jobId)) {
                    bestHost = hostId;
                }
            }
            if (bestHost == null) {
                return null;
            }
            Reservation reservation =
                    new Reservation(UUID.randomUUID().toString(), jobId, bestHost, specification);
            reservations.put(reservation.getReservationId(), reservation);
            return reservation;
        }
    }

    /**
     * Associates the platform identity with a reservation after the launch request succeeds.
     *
     * @param reservation reservation returned by {@link #reserve}
     * @param resourceId driver-assigned identity of the launched worker
     * @throws IllegalArgumentException when the reservation is no longer active
     */
    public void confirm(Reservation reservation, String resourceId) {
        Objects.requireNonNull(reservation, "reservation");
        if (resourceId == null || resourceId.trim().isEmpty()) {
            throw new IllegalArgumentException("resourceId must not be empty");
        }
        synchronized (lock) {
            if (reservations.get(reservation.getReservationId()) != reservation) {
                throw new IllegalArgumentException(
                        "Reservation " + reservation.getReservationId() + " is not active");
            }
            reservation.resourceId = resourceId;
        }
    }

    /**
     * Records a worker that was launched before this coordinator took the job over.
     *
     * <p>The worker already consumes host memory, so adoption records it without a capacity check:
     * the ledger must show the memory even when the host is already over its limit, otherwise a
     * replacement would be placed on top of it. Repeating adoption for the same worker is
     * idempotent and returns the existing reservation.
     *
     * @param jobId job that owns the worker
     * @param hostId host the worker runs on
     * @param specification resource envelope the worker was launched with
     * @param resourceId platform identity reported by the agent
     * @return the reservation that now records this worker
     */
    public Reservation adopt(
            long jobId, String hostId, WorkerSpecification specification, String resourceId) {
        if (jobId <= 0) {
            throw new IllegalArgumentException("jobId must be positive");
        }
        validateHostId(hostId);
        Objects.requireNonNull(specification, "specification");
        if (resourceId == null || resourceId.trim().isEmpty()) {
            throw new IllegalArgumentException("resourceId must not be empty");
        }
        synchronized (lock) {
            for (Reservation reservation : reservations.values()) {
                if (reservation.getJobId() == jobId
                        && resourceId.equals(reservation.getResourceId())) {
                    return reservation;
                }
            }
            Reservation reservation =
                    new Reservation(UUID.randomUUID().toString(), jobId, hostId, specification);
            reservation.resourceId = resourceId;
            reservations.put(reservation.getReservationId(), reservation);
            return reservation;
        }
    }

    /**
     * Releases one reservation.
     *
     * @param reservationId identity returned by {@link Reservation#getReservationId()}
     * @return true when an active reservation was removed
     */
    public boolean release(String reservationId) {
        if (reservationId == null) {
            return false;
        }
        synchronized (lock) {
            return reservations.remove(reservationId) != null;
        }
    }

    /**
     * Releases the reservation of a launched worker that exited.
     *
     * <p>Without this, the host would keep reserving memory for a worker that no longer exists and
     * its replacement could be rejected even though the host has room.
     *
     * @param resourceId platform identity stored by {@link #confirm}
     * @return true when a confirmed reservation of that worker was removed
     */
    public boolean releaseByResourceId(String resourceId) {
        if (resourceId == null) {
            return false;
        }
        synchronized (lock) {
            Iterator<Reservation> iterator = reservations.values().iterator();
            while (iterator.hasNext()) {
                if (resourceId.equals(iterator.next().getResourceId())) {
                    iterator.remove();
                    return true;
                }
            }
            return false;
        }
    }

    /**
     * Releases every reservation owned by a job.
     *
     * @param jobId owner job
     * @return number of reservations removed
     */
    public int releaseAll(long jobId) {
        synchronized (lock) {
            int before = reservations.size();
            reservations.values().removeIf(reservation -> reservation.getJobId() == jobId);
            return before - reservations.size();
        }
    }

    /**
     * Returns how many workers are placed or being launched for a job.
     *
     * @param jobId owner job
     * @return reservation count, including pending launches
     */
    public int workerCount(long jobId) {
        synchronized (lock) {
            int count = 0;
            for (Reservation reservation : reservations.values()) {
                if (reservation.getJobId() == jobId) {
                    count++;
                }
            }
            return count;
        }
    }

    /**
     * Returns the total memory reserved on one host, including pending launches.
     *
     * @param hostId host identity
     * @return reserved memory in MiB
     */
    public long allocatedMemoryMb(String hostId) {
        synchronized (lock) {
            return usedMemoryMb(hostId);
        }
    }

    /**
     * Drops confirmed reservations whose workers disappeared from an agent's live report.
     *
     * <p>A reservation without a platform identity is still launching and is kept. This is used to
     * reconcile with the {@code launching + running} list an agent reports in its heartbeat.
     *
     * @param hostId host whose report was received
     * @param liveResourceIds identities currently launching or running on that host
     * @return number of lost workers removed
     */
    public int reconcile(String hostId, Set<String> liveResourceIds) {
        validateHostId(hostId);
        Objects.requireNonNull(liveResourceIds, "liveResourceIds");
        synchronized (lock) {
            int before = reservations.size();
            reservations
                    .values()
                    .removeIf(
                            reservation ->
                                    reservation.getHostId().equals(hostId)
                                            && reservation.getResourceId() != null
                                            && !liveResourceIds.contains(
                                                    reservation.getResourceId()));
            return before - reservations.size();
        }
    }

    /**
     * Returns the currently registered host ids.
     *
     * @return immutable snapshot in registration order
     */
    public Set<String> hosts() {
        synchronized (lock) {
            return Collections.unmodifiableSet(new LinkedHashSet<>(hostCapacities.keySet()));
        }
    }

    private boolean preferred(String candidate, String current, long jobId) {
        int candidateWorkers = workersOfJobOnHost(candidate, jobId);
        int currentWorkers = workersOfJobOnHost(current, jobId);
        if (candidateWorkers != currentWorkers) {
            return candidateWorkers < currentWorkers;
        }
        long candidateMemory = usedMemoryMb(candidate);
        long currentMemory = usedMemoryMb(current);
        if (candidateMemory != currentMemory) {
            return candidateMemory < currentMemory;
        }
        return candidate.compareTo(current) < 0;
    }

    private int workersOfJobOnHost(String hostId, long jobId) {
        int count = 0;
        for (Reservation reservation : reservations.values()) {
            if (reservation.getJobId() == jobId && reservation.getHostId().equals(hostId)) {
                count++;
            }
        }
        return count;
    }

    private long usedMemoryMb(String hostId) {
        long memory = 0;
        for (Reservation reservation : reservations.values()) {
            if (reservation.getHostId().equals(hostId)) {
                memory += reservation.getSpecification().getMemoryMb();
            }
        }
        return memory;
    }

    private static void validateHostId(String hostId) {
        if (hostId == null || hostId.trim().isEmpty()) {
            throw new IllegalArgumentException("hostId must not be empty");
        }
    }

    /** One host-capacity reservation; its platform identity is filled in after launch. */
    public static final class Reservation {
        private final String reservationId;
        private final long jobId;
        private final String hostId;
        private final WorkerSpecification specification;
        private volatile String resourceId;

        private Reservation(
                String reservationId,
                long jobId,
                String hostId,
                WorkerSpecification specification) {
            this.reservationId = reservationId;
            this.jobId = jobId;
            this.hostId = hostId;
            this.specification = specification;
        }

        /** @return allocator-local reservation identity */
        public String getReservationId() {
            return reservationId;
        }

        /** @return owner job */
        public long getJobId() {
            return jobId;
        }

        /** @return host chosen for the worker */
        public String getHostId() {
            return hostId;
        }

        /** @return requested worker specification */
        public WorkerSpecification getSpecification() {
            return specification;
        }

        /** @return driver-assigned identity once launched, or null while pending */
        public String getResourceId() {
            return resourceId;
        }
    }
}
