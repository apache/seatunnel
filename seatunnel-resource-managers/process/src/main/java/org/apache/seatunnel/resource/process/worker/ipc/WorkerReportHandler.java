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

package org.apache.seatunnel.resource.process.worker.ipc;

import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.resource.process.task.message.TaskMetricsReport;
import org.apache.seatunnel.resource.process.task.message.TaskStatusReport;

import java.io.IOException;
import java.util.Map;

/** Receives task state, metrics and event reports for one executor. */
final class WorkerReportHandler {
    private final long jobId;
    private final SeaTunnelServer server;
    private final TaskIpcListener listener;

    WorkerReportHandler(long jobId, SeaTunnelServer server, TaskIpcListener listener) {
        this.jobId = jobId;
        this.server = server;
        this.listener = listener;
    }

    /**
     * Accepts a cleanup signal or terminal report for the connection's job. The listener fences
     * both kinds of reports by execution ID.
     */
    Void reportStatus(TaskStatusReport report) throws IOException {
        TaskExecutionState state = report.getState();
        if (state.getTaskGroupLocation().getJobId() != jobId
                || (state.getExecutionState() != ExecutionState.FAILING
                        && !state.getExecutionState().isEndState())) {
            throw new IOException("Invalid task status for job " + jobId);
        }
        listener.onStatus(report.getExecutionId(), state);
        return null;
    }

    /** Delivers the child's event through the registered worker's event service. */
    Void reportEvent(Event event) {
        server.getTaskExecutionService().reportEvent(event);
        return null;
    }

    Void reportMetrics(TaskMetricsReport report) throws IOException {
        return acceptMetrics(report, false);
    }

    Void reportFinalMetrics(TaskMetricsReport report) throws IOException {
        if (report.getExecutions().size() != 1) {
            throw new IOException("Final metrics must identify one task group of job " + jobId);
        }
        return acceptMetrics(report, true);
    }

    /** Validate ownership before publishing a periodic or final sample to the worker. */
    private Void acceptMetrics(TaskMetricsReport report, boolean terminal) throws IOException {
        Map<TaskLocation, SeaTunnelMetricsContext> snapshot = report.getMetrics();
        Map<TaskLocation, String> names = report.getNames();
        Map<TaskGroupLocation, Long> executions = report.getExecutions();
        if (executions.keySet().stream().anyMatch(group -> group.getJobId() != jobId)
                || !names.keySet().equals(snapshot.keySet())
                || snapshot.keySet().stream()
                        .anyMatch(
                                key ->
                                        key.getJobId() != jobId
                                                || !executions.containsKey(
                                                        key.getTaskGroupLocation()))) {
            throw new IOException("Invalid metric owner for job " + jobId);
        }
        listener.onMetrics(report, terminal);
        return null;
    }

    /** Consults the parent for completion only after validating the group belongs to this job. */
    Boolean taskEnded(TaskGroupLocation location) throws IOException {
        if (location.getJobId() != jobId) {
            throw new IOException("Invalid task owner for job " + jobId);
        }
        return server.taskIsEnded(location);
    }
}
