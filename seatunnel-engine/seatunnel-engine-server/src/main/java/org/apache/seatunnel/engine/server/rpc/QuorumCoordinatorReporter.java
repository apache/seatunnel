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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/**
 * Reports worker progress to the coordinator through the engine RPC frames.
 *
 * <p>Task-group state is retried until the coordinator accepts it or the node stops, because a lost
 * transition would leave the job waiting. Metrics are a periodic sample: a failed report is logged
 * and the next interval retries, so a metrics outage never blocks the data plane.
 */
@Experimental
public final class QuorumCoordinatorReporter implements CoordinatorReporter {

    private static final Logger LOG = LoggerFactory.getLogger(QuorumCoordinatorReporter.class);
    private static final long RETRY_DELAY_MILLIS = 1_000L;

    private final CoordinatorRpcClient client;
    private final BooleanSupplier running;

    /**
     * Creates the reporter.
     *
     * @param client transport that reaches the coordinator
     * @param running whether the node still serves; the status retry stops when it returns false
     */
    public QuorumCoordinatorReporter(CoordinatorRpcClient client, BooleanSupplier running) {
        this.client = Objects.requireNonNull(client, "client");
        this.running = Objects.requireNonNull(running, "running");
    }

    @Override
    public void reportTaskStatus(TaskGroupLocation location, TaskExecutionState state) {
        byte[] payload = TaskRpc.encodeTaskStatusUpdateRequest(state);
        while (running.getAsBoolean()) {
            try {
                client.invoke(TaskRpc.TASK_STATUS_UPDATE, payload);
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                LOG.warn(
                        "Reporting state {} of task group {} failed, retrying in {} ms: {}",
                        state.getExecutionState(),
                        location,
                        RETRY_DELAY_MILLIS,
                        e.getMessage());
                try {
                    Thread.sleep(RETRY_DELAY_MILLIS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    @Override
    public void reportMetrics(Map<TaskLocation, SeaTunnelMetricsContext> metrics) {
        if (metrics == null || metrics.isEmpty()) {
            return;
        }
        try {
            client.invoke(
                    CoordinatorRpc.REPORT_METRICS,
                    CoordinatorRpc.encodeMetricsSnapshotRequest(metrics));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.warn("Metrics report was interrupted; the next interval will retry");
        } catch (Exception e) {
            LOG.error(
                    "Failed to report metrics for {} task(s); the next interval will retry",
                    metrics.size(),
                    e);
        }
    }

    @Override
    public void reportEvent(Event event) {
        if (event == null) {
            return;
        }
        try {
            client.invoke(
                    CoordinatorRpc.REPORT_JOB_EVENTS,
                    CoordinatorRpc.encodeJobEventsRequest(Collections.singletonList(event)));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.warn("Job event report was interrupted; the event is dropped");
        } catch (Exception e) {
            LOG.warn("Failed to report job event {}; the event is dropped", event, e);
        }
    }
}
