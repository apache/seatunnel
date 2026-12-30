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

package org.apache.seatunnel.engine.server.process;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointErrorReportOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeAfterCheckpointOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TriggerSchemaChangeBeforeCheckpointOperation;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.process.JobProcessGeneration.Deployment;
import org.apache.seatunnel.engine.server.process.JobProcessGeneration.RetainedExecution;
import org.apache.seatunnel.engine.server.process.ipc.JobProcessChannel;
import org.apache.seatunnel.engine.server.process.lease.ExecutionLeases;
import org.apache.seatunnel.engine.server.task.error.StateStoreErrorHandlerCounter;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupOwnershipOperation.OwnershipClaim;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupAddressOperation;
import org.apache.seatunnel.engine.server.task.operation.TracingOperation;
import org.apache.seatunnel.engine.server.task.operation.source.CloseIdleReaderOperation;
import org.apache.seatunnel.engine.server.task.operation.source.LastCheckpointNotifyOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RestoredSplitOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Decodes child requests and routes them to the Worker, Master or owning member. */
final class JobProcessRequestHandler {
    private final JobProcessBackend backend;
    private final JobProcessReportHandler reports;
    private final NodeEngineImpl node;
    private final TaskExecutionService owner;
    private final EngineStateStores stores;
    private final long leaseMillis;

    JobProcessRequestHandler(
            JobProcessBackend backend,
            JobProcessReportHandler reports,
            NodeEngineImpl node,
            TaskExecutionService owner,
            EngineStateStores stores,
            long leaseMillis) {
        this.backend = backend;
        this.reports = reports;
        this.node = node;
        this.owner = owner;
        this.stores = stores;
        this.leaseMillis = leaseMillis;
    }

    // Allow only the exact operations used by the task runtime. Check the destination
    // from the deserialized operation, never from tracing metadata supplied by the child.
    static boolean permitsMasterOperation(Operation op, long jobId) {
        Class<?> type = op.getClass();
        if (type == TaskAcknowledgeOperation.class) {
            return ((TaskAcknowledgeOperation) op).getTaskLocation().getJobId() == jobId;
        }
        if (type == TaskReportStatusOperation.class) {
            return ((TaskReportStatusOperation) op).getLocation().getJobId() == jobId;
        }
        if (type == CheckpointErrorReportOperation.class) {
            return ((CheckpointErrorReportOperation) op).getTaskLocation().getJobId() == jobId;
        }
        if (type == TriggerSchemaChangeAfterCheckpointOperation.class) {
            return ((TriggerSchemaChangeAfterCheckpointOperation) op).getTaskLocation().getJobId()
                    == jobId;
        }
        if (type == TriggerSchemaChangeBeforeCheckpointOperation.class) {
            return ((TriggerSchemaChangeBeforeCheckpointOperation) op).getTaskLocation().getJobId()
                    == jobId;
        }
        if (type == GetTaskGroupAddressOperation.class) {
            return ((GetTaskGroupAddressOperation) op).targetsMasterJob(jobId);
        }
        if (type == CloseIdleReaderOperation.class) {
            return ((CloseIdleReaderOperation) op).targetsMasterJob(jobId);
        }
        return type == LastCheckpointNotifyOperation.class
                && ((LastCheckpointNotifyOperation) op).targetsMasterJob(jobId);
    }

    /**
     * Answer only the executions in this child request. A response to a live sibling is never proof
     * that a finished group's callback can still run. The first byte controls the carrier itself.
     * No master query runs under the process registry lock.
     */
    private byte[] renewLease(JobProcess child, long[] requests) throws IOException {
        long jobId = child.jobId;
        if (requests == null
                || requests.length % ExecutionLeases.WIDTH != 0
                || requests.length > ExecutionLeases.PAGE * ExecutionLeases.WIDTH) {
            throw new IOException("Invalid execution lease request for job " + jobId);
        }
        int count = requests.length / ExecutionLeases.WIDTH;
        byte[] result = new byte[count + 1];
        Map<OwnershipClaim, Integer> claims = new HashMap<>();
        synchronized (backend) {
            if (!backend.isCurrent(child.generation) || !node.isRunning()) {
                return result;
            }
            if (!child.groups.isEmpty()
                    && child.retained.isEmpty()
                    && child.groups.values().stream()
                            .noneMatch(d -> !d.dispatched || backend.hasAllocation(jobId, d))) {
                return result;
            }
            result[0] = CheckTaskGroupOwnershipOperation.OWNED;
            for (int i = 0; i < count; i++) {
                int offset = i * ExecutionLeases.WIDTH;
                TaskGroupLocation location =
                        new TaskGroupLocation(
                                jobId, Math.toIntExact(requests[offset]), requests[offset + 1]);
                long id = requests[offset + 2];
                Deployment active = child.groups.get(location);
                if (requests[offset + 3] == 0) {
                    if (active != null
                            && active.executionId == id
                            && active.dispatched
                            && backend.canExecute(jobId, active)) {
                        claims.put(active.claim, i + 1);
                    }
                } else {
                    RetainedExecution callback = child.retained.get(location);
                    if (callback != null && callback.executionId == id) {
                        claims.put(callback.claim, i + 1);
                    } else if (active != null && active.executionId == id) {
                        // The final sample is still crossing the channel. No positive grant
                        // yet, but do not revoke the callback before accepting the terminal.
                        result[i + 1] = CheckTaskGroupOwnershipOperation.RETRYABLE;
                    }
                }
            }
        }
        Map<OwnershipClaim, Byte> decisions = child.ownership.verifyOwned(claims.keySet());
        claims.forEach(
                (claim, index) ->
                        result[index] =
                                decisions.getOrDefault(
                                        claim, CheckTaskGroupOwnershipOperation.RETRYABLE));
        return result;
    }

    /**
     * Handles child-to-parent IPC commands. Rejects any command if the child is no longer the
     * current generation. Runs on the lease pool for {@code lease}, control pool for {@code
     * status}, local receipt pool for {@code terminal}, and handler pool for task/metrics/counter
     * RPCs.
     */
    Object handle(JobProcess child, String command, ObjectDataInput data) throws Exception {
        long jobId = child.jobId;
        JobProcessMetrics.Report report;
        synchronized (backend) {
            if (!backend.isCurrent(child.generation)) {
                throw new IOException("Stale job process " + jobId);
            }
            report = "report".equals(command) ? child.liveMetrics.beginReport() : null;
        }
        switch (command) {
            case "lease":
                long before = System.nanoTime();
                try {
                    return renewLease(child, data.readObject());
                } finally {
                    long now = System.nanoTime();
                    if (now - before >= TimeUnit.MILLISECONDS.toNanos(leaseMillis) / 2) {
                        backend.recordSlowLease(now);
                    }
                }
            case JobProcessChannel.CHECKPOINT_MASTER:
            case "master":
                Operation masterOperation = data.readObject();
                if (!permitsMasterOperation(masterOperation, jobId)) {
                    throw new IOException("Unsupported master operation for job " + jobId);
                }
                return NodeEngineUtil.sendOperationToMasterNode(node, masterOperation)
                        .get(55, TimeUnit.SECONDS);
            case "member":
                return forwardToMember(child, data);
            case "status":
                TaskExecutionState state = data.readObject();
                if (state.getExecutionState() != ExecutionState.FAILING) {
                    throw new IOException("Expected a failure notice for job " + jobId);
                }
                reports.acceptTerminal(child, state, null);
                return null;
            case "event":
                owner.reportEvent(data.readObject());
                return null;
            case JobProcessChannel.TERMINAL:
                TaskExecutionState terminal = data.readObject();
                if (terminal.getExecutionId() == null
                        || terminal.getTaskGroupLocation().getJobId() != jobId
                        || !terminal.getExecutionState().isEndState()) {
                    throw new IOException("Invalid terminal for job " + jobId);
                }
                Boolean hasSnapshot = data.readObject();
                if (hasSnapshot == null) {
                    reports.acceptEncodingFailure(child, terminal, data.readObject());
                } else if (hasSnapshot) {
                    receiveMetrics(child, data, JobProcessMetrics.Report.terminal(), terminal);
                } else {
                    reports.acceptTerminal(child, terminal, null);
                }
                return null;
            case "report":
                receiveMetrics(child, data, report, null);
                return null;
            case "metrics":
                TaskLocation target = data.readObject();
                if (target.getJobId() != jobId) {
                    throw new IOException("Invalid metric owner for job " + jobId);
                }
                return stores.metricsSnapshotStore()
                        .getOrDefault(target, new SeaTunnelMetricsContext());
            case JobProcessChannel.FINAL_BARRIER:
            case "ended":
                TaskGroupLocation location = data.readObject();
                if (location.getJobId() != jobId) {
                    throw new IOException("Invalid task owner for job " + jobId);
                }
                SeaTunnelServer server = node.getService(SeaTunnelServer.SERVICE_NAME);
                if (JobProcessChannel.FINAL_BARRIER.equals(command)) {
                    return server.acceptsFinalBarrier(
                            location, data.readObject(), data.readObject());
                }
                return server.taskIsEnded(location);
            default:
                return counter(jobId, command, data);
        }
    }

    private Object forwardToMember(JobProcess child, ObjectDataInput data) throws Exception {
        long jobId = child.jobId;
        Operation op = data.readObject();
        if (!(op instanceof TracingOperation) || !((TracingOperation) op).targetsJob(jobId)) {
            throw new IOException("Invalid task destination for job " + jobId);
        }
        if (op instanceof RestoredSplitOperation) {
            RestoredSplitOperation splits = (RestoredSplitOperation) op;
            if (!splits.isReadinessCheck() && splits.getExpectedExecutionId() == null) {
                throw new IOException("Unbound restored splits for job " + jobId);
            }
        }
        Address member = data.readObject();
        // A split request can synchronously assign a split whose reader sends an
        // event back to the enumerator. Re-entering Hazelcast for each local hop
        // would pin one generic operation thread per nested call.
        if (node.getThisAddress().equals(member)) {
            return backend.forward(child, (TracingOperation) op, node.getThisAddress())
                    .get(55, TimeUnit.SECONDS);
        }
        return NodeEngineUtil.sendOperationToMemberNode(node, op, member).get(55, TimeUnit.SECONDS);
    }

    /** Periodic reports reserve their order before decoding. A terminal snapshot is immutable. */
    private void receiveMetrics(
            JobProcess child,
            ObjectDataInput data,
            JobProcessMetrics.Report report,
            TaskExecutionState terminal)
            throws Exception {
        long jobId = child.jobId;
        Map<TaskLocation, SeaTunnelMetricsContext> snapshot = data.readObject();
        Map<TaskLocation, String> names = data.readObject();
        Map<TaskGroupLocation, Long> executions =
                terminal == null
                        ? data.readObject()
                        : Map.of(terminal.getTaskGroupLocation(), terminal.getExecutionId());
        if (!names.keySet().equals(snapshot.keySet())
                || snapshot.keySet().stream()
                        .anyMatch(
                                key ->
                                        key.getJobId() != jobId
                                                || executions.get(key.getTaskGroupLocation())
                                                        == null)) {
            throw new IOException("Invalid metric owner for job " + jobId);
        }
        report.group(snapshot, names, executions);
        if (terminal == null) {
            reports.acceptPeriodic(child, report, snapshot, executions);
        } else {
            reports.acceptTerminal(child, terminal, report);
        }
    }

    private Object counter(long jobId, String command, ObjectDataInput data) throws IOException {
        String key = data.readObject();
        if (!StateStoreErrorHandlerCounter.belongsToJob(key, jobId)) {
            throw new IOException("Invalid counter owner for job " + jobId);
        }
        CounterStateStore<String> store = stores.errorHandlerCounterStore();
        switch (command) {
            case "initialize":
                return store.initializeIfAbsent(key, data.<Long>readObject());
            case "get":
                return store.get(key);
            case "add":
                return store.addAndGet(key, data.<Long>readObject());
            case "set":
                store.set(key, data.<Long>readObject());
                return null;
            case "remove":
                store.remove(key);
                return null;
            default:
                throw new IOException("Unknown job process request " + command);
        }
    }
}
