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

package org.apache.seatunnel.engine.server.observability.election;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastException;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.core.MemberLeftException;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.spi.exception.TargetDisconnectedException;
import com.hazelcast.spi.exception.TargetNotMemberException;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

/**
 * Tracks cluster master election and coordinator failover state on each Zeta node.
 *
 * <p>Every node maintains its own local, non-blocking view so operators can query {@code
 * /cluster/election} across all members to detect no-master ({@code sum(activeMasterCount) == 0}),
 * split-brain ({@code sum(activeMasterCount) > 1}), master count degradation, stuck coordinator
 * activation, and slow failover job restoration.
 *
 * <p>Thread safety and timestamp semantics: all mutable state below is owned by this service and
 * guarded by {@code synchronized (this)}. Every timestamp recorded or returned by this service
 * ({@code generatedAt}, {@code startTimestamp}, {@code completedTimestamp}, {@code
 * activationStartTimestamp}, {@code jobRestoreStartTimestamp}, and {@link ElectionEvent#timestamp})
 * is measured from the serving node's local wall clock ({@link System#currentTimeMillis()}) when
 * the local transition executes or the membership change is observed, rather than a cluster-wide
 * synchronized clock.
 */
public class ElectionMonitorService {

    public static final int DEFAULT_MAX_HISTORY_SIZE = 32;

    private static final int MAX_CAUSE_UNWRAP_DEPTH = 8;

    private final Node node;
    private final int maxHistorySize;
    private final BooleanSupplier coordinatorActiveSupplier;

    /** Guarded by {@code this}; newest-first bounded ring buffer of locally observed events. */
    private final Deque<ElectionEvent> history = new ArrayDeque<>();

    /** Guarded by {@code this}; last master address observed from local Hazelcast membership. */
    private Address lastKnownMasterAddress;

    /** Guarded by {@code this}; cumulative locally observed master address changes. */
    private long masterChanges;

    /**
     * Guarded by {@code this}; monotonically incremented on activation start, activation failure,
     * and step-down to fence stale async callbacks from an earlier leadership term.
     */
    private long generation;

    /** Guarded by {@code this}; true while local coordinator activation is running. */
    private boolean activating;

    /** Guarded by {@code this}; local epoch-ms start time of the current activation, or 0. */
    private long activationStartTimestamp;

    /** Guarded by {@code this}; true while async master-switch job restoration is running. */
    private boolean jobRestoring;

    /** Guarded by {@code this}; local epoch-ms start time of the current job restore, or 0. */
    private long jobRestoreStartTimestamp;

    /** Guarded by {@code this}; latest completed or failed local activation record, or null. */
    private ActivationRecord latestActivation;

    /** Guarded by {@code this}; latest completed or failed local job restore record, or null. */
    private JobRestoreRecord latestJobRestore;

    public ElectionMonitorService(Node node) {
        this(node, DEFAULT_MAX_HISTORY_SIZE, () -> false);
    }

    public ElectionMonitorService(Node node, BooleanSupplier coordinatorActiveSupplier) {
        this(node, DEFAULT_MAX_HISTORY_SIZE, coordinatorActiveSupplier);
    }

    public ElectionMonitorService(Node node, int maxHistorySize) {
        this(node, maxHistorySize, () -> false);
    }

    public ElectionMonitorService(
            Node node, int maxHistorySize, BooleanSupplier coordinatorActiveSupplier) {
        if (maxHistorySize <= 0) {
            throw new IllegalArgumentException(
                    "maxHistorySize must be positive: " + maxHistorySize);
        }
        this.node = node;
        this.maxHistorySize = maxHistorySize;
        this.coordinatorActiveSupplier =
                coordinatorActiveSupplier == null ? () -> false : coordinatorActiveSupplier;
        this.lastKnownMasterAddress = currentMasterAddress();
    }

    public synchronized void onMembershipChanged() {
        refreshMasterState();
    }

    public synchronized long onActivationStarted(long startTimestamp) {
        refreshMasterState();
        this.generation++;
        this.activating = true;
        this.activationStartTimestamp = startTimestamp;
        this.jobRestoring = false;
        this.jobRestoreStartTimestamp = 0L;
        return this.generation;
    }

    public synchronized void onActivationCompleted(
            long generation, long startTimestamp, long completedTimestamp) {
        if (generation != this.generation) {
            return;
        }
        Address currentMaster = refreshMasterState();
        long durationMillis = Math.max(0L, completedTimestamp - startTimestamp);
        this.activating = false;
        this.activationStartTimestamp = 0L;
        this.latestActivation =
                ActivationRecord.builder()
                        .status(OperationStatus.SUCCEEDED)
                        .startTimestamp(startTimestamp)
                        .completedTimestamp(completedTimestamp)
                        .durationMillis(durationMillis)
                        .build();
        addHistory(
                ElectionEvent.builder()
                        .eventType(ElectionEventType.ACTIVATION_SUCCEEDED)
                        .timestamp(completedTimestamp)
                        .masterAddress(formatAddress(currentMaster))
                        .durationMillis(durationMillis)
                        .build());
    }

    public synchronized void onActivationFailed(
            long generation, long startTimestamp, long failedTimestamp, Throwable cause) {
        if (generation != this.generation) {
            return;
        }
        Address currentMaster = refreshMasterState();
        long durationMillis = Math.max(0L, failedTimestamp - startTimestamp);
        FailureSummary failure = classifyFailure(cause, true);
        this.generation++;
        this.activating = false;
        this.activationStartTimestamp = 0L;
        this.jobRestoring = false;
        this.jobRestoreStartTimestamp = 0L;
        this.latestActivation =
                ActivationRecord.builder()
                        .status(OperationStatus.FAILED)
                        .startTimestamp(startTimestamp)
                        .completedTimestamp(failedTimestamp)
                        .durationMillis(durationMillis)
                        .failureCode(failure.code)
                        .failureReason(failure.summary)
                        .build();
        addHistory(
                ElectionEvent.builder()
                        .eventType(ElectionEventType.ACTIVATION_FAILED)
                        .timestamp(failedTimestamp)
                        .masterAddress(formatAddress(currentMaster))
                        .durationMillis(durationMillis)
                        .failureCode(failure.code)
                        .failureReason(failure.summary)
                        .build());
    }

    public synchronized void onSteppedDown(long timestamp) {
        Address currentMaster = refreshMasterState();
        this.generation++;
        this.activating = false;
        this.activationStartTimestamp = 0L;
        this.jobRestoring = false;
        this.jobRestoreStartTimestamp = 0L;
        addHistory(
                ElectionEvent.builder()
                        .eventType(ElectionEventType.STEPPED_DOWN)
                        .timestamp(timestamp)
                        .masterAddress(formatAddress(currentMaster))
                        .build());
    }

    public synchronized void onJobRestoreStarted(long generation, long startTimestamp) {
        if (generation != this.generation) {
            return;
        }
        this.jobRestoring = true;
        this.jobRestoreStartTimestamp = startTimestamp;
    }

    public synchronized void onJobRestoreCompleted(
            long generation,
            long startTimestamp,
            long completedTimestamp,
            int restoredJobCount,
            int failedJobCount) {
        if (generation != this.generation) {
            return;
        }
        long durationMillis = Math.max(0L, completedTimestamp - startTimestamp);
        boolean hasFailures = failedJobCount > 0;
        this.jobRestoring = false;
        this.jobRestoreStartTimestamp = 0L;
        FailureReasonCode failureCode =
                hasFailures ? FailureReasonCode.PARTIAL_JOB_RESTORE_FAILURE : null;
        String failureReason =
                hasFailures
                        ? String.format(
                                "%d job(s) failed during master switch restore; see server logs for details",
                                failedJobCount)
                        : null;
        this.latestJobRestore =
                JobRestoreRecord.builder()
                        .status(hasFailures ? OperationStatus.FAILED : OperationStatus.COMPLETED)
                        .startTimestamp(startTimestamp)
                        .completedTimestamp(completedTimestamp)
                        .durationMillis(durationMillis)
                        .restoredJobCount(restoredJobCount)
                        .failedJobCount(failedJobCount)
                        .failureCode(failureCode)
                        .failureReason(failureReason)
                        .build();
        addHistory(
                ElectionEvent.builder()
                        .eventType(
                                hasFailures
                                        ? ElectionEventType.JOB_RESTORE_FAILED
                                        : ElectionEventType.JOB_RESTORE_COMPLETED)
                        .timestamp(completedTimestamp)
                        .masterAddress(formatAddress(currentMasterAddress()))
                        .durationMillis(durationMillis)
                        .restoredJobCount(restoredJobCount)
                        .failedJobCount(failedJobCount)
                        .failureCode(failureCode)
                        .failureReason(failureReason)
                        .build());
    }

    public synchronized void onJobRestoreFailed(
            long generation,
            long startTimestamp,
            long failedTimestamp,
            int restoredJobCount,
            int failedJobCount,
            Throwable cause) {
        if (generation != this.generation) {
            return;
        }
        long durationMillis = Math.max(0L, failedTimestamp - startTimestamp);
        FailureSummary failure = classifyFailure(cause, false);
        this.jobRestoring = false;
        this.jobRestoreStartTimestamp = 0L;
        this.latestJobRestore =
                JobRestoreRecord.builder()
                        .status(OperationStatus.FAILED)
                        .startTimestamp(startTimestamp)
                        .completedTimestamp(failedTimestamp)
                        .durationMillis(durationMillis)
                        .restoredJobCount(restoredJobCount)
                        .failedJobCount(failedJobCount)
                        .failureCode(failure.code)
                        .failureReason(failure.summary)
                        .build();
        addHistory(
                ElectionEvent.builder()
                        .eventType(ElectionEventType.JOB_RESTORE_FAILED)
                        .timestamp(failedTimestamp)
                        .masterAddress(formatAddress(currentMasterAddress()))
                        .durationMillis(durationMillis)
                        .restoredJobCount(restoredJobCount)
                        .failedJobCount(failedJobCount)
                        .failureCode(failure.code)
                        .failureReason(failure.summary)
                        .build());
    }

    public synchronized ElectionOverviewSnapshot getOverview() {
        Address currentMaster = refreshMasterState();
        int activeMasterCount = node != null && node.isMaster() ? 1 : 0;
        return ElectionOverviewSnapshot.builder()
                .generatedAt(System.currentTimeMillis())
                .activeMasterCount(activeMasterCount)
                .totalMasterCount(currentTotalMasterCount())
                .coordinatorActive(coordinatorActiveSupplier.getAsBoolean())
                .masterAddress(formatAddress(currentMaster))
                .masterChanges(masterChanges)
                .latestActivation(latestActivation)
                .latestJobRestore(latestJobRestore)
                .inProgress(
                        new InProgressElection(
                                activating,
                                activationStartTimestamp,
                                jobRestoring,
                                jobRestoreStartTimestamp))
                .history(Collections.unmodifiableList(new ArrayList<>(history)))
                .build();
    }

    public synchronized List<ElectionEvent> getHistory(int limit, ElectionEventType eventType) {
        refreshMasterState();
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive: " + limit);
        }
        List<ElectionEvent> result = new ArrayList<>();
        for (ElectionEvent event : history) {
            if (eventType != null && event.getEventType() != eventType) {
                continue;
            }
            result.add(event);
            if (result.size() >= limit) {
                break;
            }
        }
        return result;
    }

    private Address refreshMasterState() {
        Address currentMasterAddress = currentMasterAddress();
        if (currentMasterAddress == null) {
            return null;
        }
        if (lastKnownMasterAddress == null) {
            lastKnownMasterAddress = currentMasterAddress;
            return currentMasterAddress;
        }
        if (!lastKnownMasterAddress.equals(currentMasterAddress)) {
            Address previous = lastKnownMasterAddress;
            long now = System.currentTimeMillis();
            lastKnownMasterAddress = currentMasterAddress;
            masterChanges++;
            addHistory(
                    ElectionEvent.builder()
                            .eventType(ElectionEventType.MASTER_CHANGED)
                            .timestamp(now)
                            .previousMasterAddress(formatAddress(previous))
                            .masterAddress(formatAddress(currentMasterAddress))
                            .build());
        }
        return currentMasterAddress;
    }

    private void addHistory(ElectionEvent event) {
        history.addFirst(event);
        while (history.size() > maxHistorySize) {
            history.removeLast();
        }
    }

    private Address currentMasterAddress() {
        return node == null ? null : node.getMasterAddress();
    }

    private int currentTotalMasterCount() {
        if (node == null || node.getClusterService() == null) {
            return 0;
        }
        Collection<Member> members = node.getClusterService().getMembers();
        if (members == null) {
            return 0;
        }
        int count = 0;
        for (Member member : members) {
            if (member != null && !member.isLiteMember()) {
                count++;
            }
        }
        return count;
    }

    private static String formatAddress(Address address) {
        if (address == null) {
            return null;
        }
        return address.getHost() + ":" + address.getPort();
    }

    private static FailureSummary classifyFailure(Throwable cause, boolean activation) {
        FailureReasonCode code = resolveFailureCode(cause);
        String summary;
        switch (code) {
            case INTERRUPTED:
                summary =
                        activation
                                ? "Coordinator activation interrupted; see server logs for details"
                                : "Master-switch job restore interrupted; see server logs for details";
                break;
            case TIMEOUT:
                summary =
                        activation
                                ? "Coordinator activation timed out; see server logs for details"
                                : "Master-switch job restore timed out; see server logs for details";
                break;
            case CLUSTER_UNAVAILABLE:
                summary =
                        activation
                                ? "Cluster membership unavailable during activation; see server logs for details"
                                : "Cluster membership unavailable during job restore; see server logs for details";
                break;
            case INTERNAL_ERROR:
            default:
                summary =
                        activation
                                ? "Coordinator activation failed; see server logs for details"
                                : "Master-switch job restore failed; see server logs for details";
                break;
        }
        return new FailureSummary(code, summary);
    }

    private static FailureReasonCode resolveFailureCode(Throwable cause) {
        Throwable current = unwrapFailure(cause);
        int depth = 0;
        while (current != null && depth < MAX_CAUSE_UNWRAP_DEPTH) {
            if (current instanceof InterruptedException) {
                return FailureReasonCode.INTERRUPTED;
            }
            if (current instanceof TimeoutException) {
                return FailureReasonCode.TIMEOUT;
            }
            if (current instanceof HazelcastInstanceNotActiveException
                    || current instanceof MemberLeftException
                    || current instanceof TargetNotMemberException
                    || current instanceof TargetDisconnectedException
                    || current instanceof HazelcastException) {
                return FailureReasonCode.CLUSTER_UNAVAILABLE;
            }
            current = current.getCause();
            depth++;
        }
        return FailureReasonCode.INTERNAL_ERROR;
    }

    private static Throwable unwrapFailure(Throwable cause) {
        Throwable current = cause;
        int depth = 0;
        while (current != null
                && depth < MAX_CAUSE_UNWRAP_DEPTH
                && (current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
            depth++;
        }
        return current;
    }

    @AllArgsConstructor
    private static final class FailureSummary {
        private final FailureReasonCode code;
        private final String summary;
    }

    public enum ElectionEventType {
        MASTER_CHANGED,
        ACTIVATION_SUCCEEDED,
        ACTIVATION_FAILED,
        STEPPED_DOWN,
        JOB_RESTORE_COMPLETED,
        JOB_RESTORE_FAILED
    }

    public enum OperationStatus {
        SUCCEEDED,
        COMPLETED,
        FAILED
    }

    /** Bounded, public failure classification exposed by election REST endpoints. */
    public enum FailureReasonCode {
        INTERRUPTED,
        TIMEOUT,
        CLUSTER_UNAVAILABLE,
        PARTIAL_JOB_RESTORE_FAILURE,
        INTERNAL_ERROR
    }

    @Getter
    @AllArgsConstructor
    public static final class InProgressElection {
        private final boolean activating;
        private final long activationStartTimestamp;
        private final boolean jobRestoring;
        private final long jobRestoreStartTimestamp;
    }

    @Getter
    @Builder
    public static final class ActivationRecord {
        private final OperationStatus status;
        private final long startTimestamp;
        private final long completedTimestamp;
        private final long durationMillis;
        private final FailureReasonCode failureCode;
        private final String failureReason;
    }

    @Getter
    @Builder
    public static final class JobRestoreRecord {
        private final OperationStatus status;
        private final long startTimestamp;
        private final long completedTimestamp;
        private final long durationMillis;
        private final int restoredJobCount;
        private final int failedJobCount;
        private final FailureReasonCode failureCode;
        private final String failureReason;
    }

    @Getter
    @Builder
    public static final class ElectionEvent {
        private final ElectionEventType eventType;
        private final long timestamp;
        private final String previousMasterAddress;
        private final String masterAddress;
        private final Long durationMillis;
        private final Integer restoredJobCount;
        private final Integer failedJobCount;
        private final FailureReasonCode failureCode;
        private final String failureReason;
    }

    @Getter
    @Builder
    public static final class ElectionOverviewSnapshot {
        private final long generatedAt;
        private final int activeMasterCount;
        private final int totalMasterCount;
        private final boolean coordinatorActive;
        private final String masterAddress;
        private final long masterChanges;
        private final ActivationRecord latestActivation;
        private final JobRestoreRecord latestJobRestore;
        private final InProgressElection inProgress;
        private final List<ElectionEvent> history;
    }
}
