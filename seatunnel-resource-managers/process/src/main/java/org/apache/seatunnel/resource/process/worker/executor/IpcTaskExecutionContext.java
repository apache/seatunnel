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

package org.apache.seatunnel.resource.process.worker.executor;

import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.execution.policy.TaskExecutionPolicy;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.Logger;

/**
 * {@link TaskExecutionContext} used inside an isolated job JVM, routing cluster RPCs, metrics
 * restoration, and error counters through the owning worker's {@link TaskIpcClient}.
 */
final class IpcTaskExecutionContext extends TaskExecutionContext {
    private final TaskIpcClient client;

    IpcTaskExecutionContext(
            Task task,
            TaskExecutionService taskExecutionService,
            TaskIpcClient client,
            TaskExecutionPolicy policy) {
        super(task, taskExecutionService, client, policy);
        this.client = client;
    }

    @Override
    public ILogger getLogger() {
        return Logger.getLogger(getTask().getClass());
    }

    @Override
    public SeaTunnelMetricsContext getOrCreateMetricsContext(TaskLocation taskLocation) {
        return client.restoreMetrics(taskLocation);
    }

    @Override
    public EngineStateStores getStateStores() {
        return client.getStateStores();
    }
}
