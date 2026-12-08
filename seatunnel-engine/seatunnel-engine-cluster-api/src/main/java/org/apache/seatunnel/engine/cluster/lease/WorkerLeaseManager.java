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

package org.apache.seatunnel.engine.cluster.lease;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.membership.WorkerMember;
import org.apache.seatunnel.engine.cluster.metadata.MetadataSnapshot;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.LongSupplier;

/**
 * Coordinator-side registry of worker registration, heartbeat renewal and lease expiry.
 *
 * <p>This replaces the Hazelcast member view on the quorum control plane. Every successful
 * heartbeat renews a worker's lease; when the lease plus a safety margin elapses, or when the
 * transport reports the configured number of explicit connection failures, the manager fences the
 * worker and returns the event that must be committed as a {@code WorkerFenced} metadata record.
 *
 * <p>All decisions use an injected monotonic clock. The manager itself never sleeps or schedules:
 * the coordinator calls {@link #expireLeases()} periodically and commits the returned events, which
 * keeps lease expiry deterministic and replayable.
 */
@Experimental
public final class WorkerLeaseManager {

    private final WorkerLeaseConfig config;
    private final LongSupplier clock;
    private final Map<String, LeasedWorker> workers = new LinkedHashMap<>();
    private long nextEpoch = 1L;

    public WorkerLeaseManager(WorkerLeaseConfig config) {
        this(config, System::nanoTime);
    }

    /**
     * @param config lease timing policy
     * @param clock monotonic nanosecond clock, injected by tests
     */
    public WorkerLeaseManager(WorkerLeaseConfig config, LongSupplier clock) {
        this.config = Objects.requireNonNull(config, "config");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public WorkerLeaseConfig getConfig() {
        return config;
    }

    /**
     * Registers a worker process or renews an existing registration.
     *
     * <p>Re-registration by the same live process is treated as a renewal and keeps its epoch. A
     * different process instance for the same worker id supersedes the old process immediately,
     * without waiting for the lease, and receives a higher epoch. A previously fenced process may
     * not return unchanged.
     *
     * @param workerId stable worker identity
     * @param processInstanceId identity of the process that is registering
     * @param address address used by the control plane
     * @return the accepted epoch, or a rejection reason
     */
    public synchronized RegistrationResult register(
            String workerId, String processInstanceId, String address) {
        requireText(workerId, "workerId");
        requireText(processInstanceId, "processInstanceId");
        requireText(address, "address");
        long now = clock.getAsLong();
        LeasedWorker existing = workers.get(workerId);
        if (existing != null) {
            if (existing.processInstanceId.equals(processInstanceId)) {
                if (existing.fenced) {
                    return RegistrationResult.rejected(
                            "worker "
                                    + workerId
                                    + " process "
                                    + processInstanceId
                                    + " was fenced; restart with a new process instance id");
                }
                existing.lastSeenNanos = now;
                existing.consecutiveRpcFailures = 0;
                return RegistrationResult.accepted(workerId, existing.epoch, null);
            }
            fence(
                    existing,
                    ExpiryReason.REPLACED_BY_NEW_PROCESS,
                    "new process instance registered");
            long epoch = nextEpoch++;
            workers.put(
                    workerId, new LeasedWorker(workerId, processInstanceId, address, epoch, now));
            return RegistrationResult.accepted(workerId, epoch, existing.processInstanceId);
        }
        long epoch = nextEpoch++;
        workers.put(workerId, new LeasedWorker(workerId, processInstanceId, address, epoch, now));
        return RegistrationResult.accepted(workerId, epoch, null);
    }

    /**
     * Renews a worker lease.
     *
     * @param workerId worker identity
     * @param processInstanceId process that sends the heartbeat
     * @param epoch epoch returned by registration
     * @return whether the heartbeat was accepted, with the current epoch when stale
     */
    public synchronized HeartbeatResult heartbeat(
            String workerId, String processInstanceId, long epoch) {
        LeasedWorker worker = workers.get(workerId);
        if (worker == null) {
            return HeartbeatResult.rejected(-1L, "worker is not registered");
        }
        if (worker.fenced) {
            return HeartbeatResult.rejected(worker.epoch, "worker is fenced");
        }
        if (!worker.processInstanceId.equals(processInstanceId)) {
            return HeartbeatResult.rejected(worker.epoch, "heartbeat came from a stale process");
        }
        if (worker.epoch != epoch) {
            return HeartbeatResult.rejected(worker.epoch, "heartbeat carried a stale epoch");
        }
        worker.lastSeenNanos = clock.getAsLong();
        worker.consecutiveRpcFailures = 0;
        return HeartbeatResult.accepted(worker.epoch);
    }

    /**
     * Records an explicit transport failure (connection refused or reset) for a worker.
     *
     * <p>When the configured threshold is reached the worker is fenced without waiting for the
     * lease, which handles a crashed process quickly.
     *
     * @param workerId worker identity
     * @param processInstanceId process the failure belongs to
     * @param epoch epoch the caller believes is current
     * @return the expiry event when this failure crossed the threshold
     */
    public synchronized Optional<LeaseExpiry> reportRpcFailure(
            String workerId, String processInstanceId, long epoch) {
        LeasedWorker worker = workers.get(workerId);
        if (worker == null || worker.fenced) {
            return Optional.empty();
        }
        if (!worker.processInstanceId.equals(processInstanceId) || worker.epoch != epoch) {
            return Optional.empty();
        }
        worker.consecutiveRpcFailures++;
        if (worker.consecutiveRpcFailures >= config.getRpcFailureThreshold()) {
            return Optional.of(
                    fence(worker, ExpiryReason.RPC_FAILURE_THRESHOLD, "transport failed"));
        }
        return Optional.empty();
    }

    /**
     * Removes a worker that left gracefully.
     *
     * @param workerId worker identity
     * @return the leave event, or empty when the worker was unknown or already fenced
     */
    public synchronized Optional<LeaseExpiry> leave(String workerId) {
        LeasedWorker worker = workers.get(workerId);
        if (worker == null || worker.fenced) {
            return Optional.empty();
        }
        return Optional.of(fence(worker, ExpiryReason.LEFT, "worker left"));
    }

    /** @return workers whose lease expired since the last check */
    public synchronized List<LeaseExpiry> expireLeases() {
        return expireLeases(clock.getAsLong());
    }

    /**
     * @param nowNanos monotonic time to evaluate against
     * @return workers whose lease expired since the last check
     */
    public synchronized List<LeaseExpiry> expireLeases(long nowNanos) {
        long timeoutNanos = config.fenceTimeoutMillis() * 1_000_000L;
        List<LeaseExpiry> expired = new ArrayList<>();
        for (LeasedWorker worker : workers.values()) {
            if (worker.fenced) {
                continue;
            }
            if (nowNanos - worker.lastSeenNanos >= timeoutNanos) {
                expired.add(fence(worker, ExpiryReason.LEASE_EXPIRED, "lease expired"));
            }
        }
        return expired;
    }

    /**
     * Seeds the manager from committed membership metadata.
     *
     * <p>A coordinator that just took over has an empty in-memory lease table but a complete set of
     * committed {@code WorkerRegistered}/{@code WorkerFenced} records. Seeding adopts those members
     * and continues the epoch sequence above every seeded epoch, so a worker that reconnects with
     * its committed epoch is accepted and a new process still supersedes the old one.
     *
     * @param entries committed worker entries
     */
    public synchronized void restore(Collection<MetadataSnapshot.WorkerEntry> entries) {
        long now = clock.getAsLong();
        long highestEpoch = nextEpoch - 1;
        for (MetadataSnapshot.WorkerEntry entry : entries) {
            LeasedWorker worker =
                    new LeasedWorker(
                            entry.getWorkerId(),
                            entry.getProcessInstanceId(),
                            entry.getAddress(),
                            entry.getWorkerEpoch(),
                            now);
            worker.fenced = entry.isFenced();
            workers.put(entry.getWorkerId(), worker);
            highestEpoch = Math.max(highestEpoch, entry.getWorkerEpoch());
        }
        nextEpoch = highestEpoch + 1;
    }

    /** @return all live workers, excluding fenced ones */
    public synchronized Collection<WorkerMember> activeMembers() {
        List<WorkerMember> members = new ArrayList<>();
        for (LeasedWorker worker : workers.values()) {
            if (!worker.fenced) {
                members.add(worker.toMember());
            }
        }
        return Collections.unmodifiableList(members);
    }

    /** @return immutable view of one worker, including fenced ones, for diagnostics */
    public synchronized Optional<WorkerLeaseState> worker(String workerId) {
        LeasedWorker worker = workers.get(workerId);
        return worker == null ? Optional.empty() : Optional.of(worker.toState());
    }

    private LeaseExpiry fence(LeasedWorker worker, ExpiryReason reason, String detail) {
        worker.fenced = true;
        return new LeaseExpiry(worker.toMember(), worker.epoch, reason, detail);
    }

    private static void requireText(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }

    /** Result of a registration or re-registration. */
    public static final class RegistrationResult {

        private final boolean accepted;
        private final String workerId;
        private final long epoch;
        private final String replacedProcessInstanceId;
        private final String rejectionReason;

        private RegistrationResult(
                boolean accepted,
                String workerId,
                long epoch,
                String replacedProcessInstanceId,
                String rejectionReason) {
            this.accepted = accepted;
            this.workerId = workerId;
            this.epoch = epoch;
            this.replacedProcessInstanceId = replacedProcessInstanceId;
            this.rejectionReason = rejectionReason;
        }

        static RegistrationResult accepted(
                String workerId, long epoch, String replacedProcessInstanceId) {
            return new RegistrationResult(true, workerId, epoch, replacedProcessInstanceId, null);
        }

        static RegistrationResult rejected(String reason) {
            return new RegistrationResult(false, null, -1L, null, reason);
        }

        public boolean isAccepted() {
            return accepted;
        }

        public String getWorkerId() {
            return workerId;
        }

        public long getEpoch() {
            return epoch;
        }

        /** @return process instance that was superseded by this registration, or {@code null} */
        public String getReplacedProcessInstanceId() {
            return replacedProcessInstanceId;
        }

        public String getRejectionReason() {
            return rejectionReason;
        }

        @Override
        public String toString() {
            return accepted
                    ? "RegistrationResult{accepted, workerId="
                            + workerId
                            + ", epoch="
                            + epoch
                            + ", replaced="
                            + replacedProcessInstanceId
                            + "}"
                    : "RegistrationResult{rejected: " + rejectionReason + "}";
        }
    }

    /** Result of a heartbeat renewal. */
    public static final class HeartbeatResult {

        private final boolean accepted;
        private final long currentEpoch;
        private final String rejectionReason;

        private HeartbeatResult(boolean accepted, long currentEpoch, String rejectionReason) {
            this.accepted = accepted;
            this.currentEpoch = currentEpoch;
            this.rejectionReason = rejectionReason;
        }

        static HeartbeatResult accepted(long epoch) {
            return new HeartbeatResult(true, epoch, null);
        }

        static HeartbeatResult rejected(long currentEpoch, String reason) {
            return new HeartbeatResult(false, currentEpoch, reason);
        }

        public boolean isAccepted() {
            return accepted;
        }

        /**
         * @return epoch the coordinator considers current, so a worker with a stale epoch can learn
         *     the new one and re-register
         */
        public long getCurrentEpoch() {
            return currentEpoch;
        }

        public String getRejectionReason() {
            return rejectionReason;
        }

        @Override
        public String toString() {
            return accepted
                    ? "HeartbeatResult{accepted, epoch=" + currentEpoch + "}"
                    : "HeartbeatResult{rejected: " + rejectionReason + "}";
        }
    }

    /** Event produced when a worker stops being a live member. */
    public static final class LeaseExpiry {

        private final WorkerMember member;
        private final long workerEpoch;
        private final ExpiryReason reason;
        private final String detail;

        LeaseExpiry(WorkerMember member, long workerEpoch, ExpiryReason reason, String detail) {
            this.member = member;
            this.workerEpoch = workerEpoch;
            this.reason = reason;
            this.detail = detail;
        }

        public WorkerMember getMember() {
            return member;
        }

        public long getWorkerEpoch() {
            return workerEpoch;
        }

        public ExpiryReason getReason() {
            return reason;
        }

        public String getDetail() {
            return detail;
        }

        public String workerId() {
            return member.getWorkerId();
        }

        @Override
        public String toString() {
            return "LeaseExpiry{workerId="
                    + member.getWorkerId()
                    + ", epoch="
                    + workerEpoch
                    + ", reason="
                    + reason
                    + "}";
        }
    }

    /** Why a worker was fenced. */
    public enum ExpiryReason {
        LEASE_EXPIRED,
        RPC_FAILURE_THRESHOLD,
        REPLACED_BY_NEW_PROCESS,
        LEFT
    }

    /** Immutable diagnostic view of one worker's lease. */
    public static final class WorkerLeaseState {

        private final WorkerMember member;
        private final long epoch;
        private final boolean fenced;
        private final int consecutiveRpcFailures;

        WorkerLeaseState(
                WorkerMember member, long epoch, boolean fenced, int consecutiveRpcFailures) {
            this.member = member;
            this.epoch = epoch;
            this.fenced = fenced;
            this.consecutiveRpcFailures = consecutiveRpcFailures;
        }

        public WorkerMember getMember() {
            return member;
        }

        public long getEpoch() {
            return epoch;
        }

        public boolean isFenced() {
            return fenced;
        }

        public int getConsecutiveRpcFailures() {
            return consecutiveRpcFailures;
        }
    }

    private static final class LeasedWorker {

        private final String workerId;
        private final String processInstanceId;
        private final String address;
        private final long epoch;
        private long lastSeenNanos;
        private int consecutiveRpcFailures;
        private boolean fenced;

        LeasedWorker(
                String workerId,
                String processInstanceId,
                String address,
                long epoch,
                long lastSeenNanos) {
            this.workerId = workerId;
            this.processInstanceId = processInstanceId;
            this.address = address;
            this.epoch = epoch;
            this.lastSeenNanos = lastSeenNanos;
        }

        WorkerMember toMember() {
            return new WorkerMember(workerId, address, processInstanceId);
        }

        WorkerLeaseState toState() {
            return new WorkerLeaseState(toMember(), epoch, fenced, consecutiveRpcFailures);
        }
    }
}
