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

import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.task.error.StateStoreErrorHandlerCounter;
import org.apache.seatunnel.resource.process.task.message.CounterUpdate;
import org.apache.seatunnel.resource.process.task.message.FinalBarrierRequest;
import org.apache.seatunnel.resource.process.task.message.TaskAttemptId;

import java.io.IOException;

/** Handles only job-scoped state access. All authoritative stores remain on the cluster member. */
final class WorkerStateHandler {
    private final long jobId;
    private final EngineStateStores stores;

    WorkerStateHandler(long jobId, EngineStateStores stores) {
        this.jobId = jobId;
        this.stores = stores;
    }

    /** Verify the assigned job before looking up its authoritative barrier state. */
    Boolean acceptsFinalBarrier(FinalBarrierRequest request) throws IOException {
        TaskAttemptId attempt = request.getAttempt();
        if (attempt.getGroup().getJobId() != jobId) {
            throw new IOException("Invalid final barrier owner for job " + jobId);
        }
        return stores.finalCheckpointStore()
                .acceptsBarrier(
                        attempt.getGroup(), attempt.getExecutionId(), request.getTimestamp());
    }

    Boolean initializeCounter(CounterUpdate update) throws IOException {
        return counters().initializeIfAbsent(counterKey(update.getKey()), update.getValue());
    }

    Long getCounter(String key) throws IOException {
        return counters().get(counterKey(key));
    }

    Long addCounter(CounterUpdate update) throws IOException {
        return counters().addAndGet(counterKey(update.getKey()), update.getValue());
    }

    Void setCounter(CounterUpdate update) throws IOException {
        counters().set(counterKey(update.getKey()), update.getValue());
        return null;
    }

    Void removeCounter(String key) throws IOException {
        counters().remove(counterKey(key));
        return null;
    }

    /** Returns the snapshot owned by this job or an empty context for a new task. */
    SeaTunnelMetricsContext restoreMetrics(TaskLocation target) throws IOException {
        if (target.getJobId() != jobId) {
            throw new IOException("Invalid metric owner for job " + jobId);
        }
        return stores.metricsSnapshotStore().getOrDefault(target, new SeaTunnelMetricsContext());
    }

    private CounterStateStore<String> counters() {
        return stores.errorHandlerCounterStore();
    }

    /** Checks the job namespace before any error-counter read or mutation. */
    private String counterKey(String key) throws IOException {
        if (!StateStoreErrorHandlerCounter.belongsToJob(key, jobId)) {
            throw new IOException("Invalid counter owner for job " + jobId);
        }
        return key;
    }
}
