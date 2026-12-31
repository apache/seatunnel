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

package org.apache.seatunnel.resource.process.allocation;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import com.hazelcast.core.HazelcastOverloadException;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Keeps terminal reports on the worker until the master acknowledges the exact attempt. A report
 * can outlive its JVM and slot, including across a coordinator election.
 */
@Slf4j
public final class TaskGroupReports implements AutoCloseable {
    private final ConcurrentMap<TaskGroupLocation, TaskGroupDeployment> pending =
            new ConcurrentHashMap<>();
    private final Consumer<TaskExecutionState> notifyMaster;
    private volatile boolean closed;

    public TaskGroupReports(Consumer<TaskExecutionState> notifyMaster) {
        this.notifyMaster = notifyMaster;
    }

    /** Returns the attempt awaiting acknowledgement, or null if no report is in flight. */
    public TaskGroupDeployment pending(TaskGroupLocation group) {
        return pending.get(group);
    }

    /** A newly accepted deployment makes an older receipt irrelevant to takeover. */
    void supersede(TaskGroupLocation group) {
        pending.remove(group);
    }

    /**
     * Publish the receipt before releasing the job monitor. A fast child can finish before
     * deployment returns. The deployment response itself reports a failed launch.
     */
    void publish(TaskGroupDeployment attempt, TaskExecutionState state) {
        pending.put(attempt.group, attempt);
        attempt.result.whenComplete(
                (result, error) -> {
                    if (closed || error != null || !result.isSuccess()) {
                        pending.remove(attempt.group, attempt);
                        return;
                    }
                    submit(attempt, state.withExecutionId(attempt.id));
                });
    }

    /** Keep cluster I/O off the process watch and the IPC reader. */
    private void submit(TaskGroupDeployment attempt, TaskExecutionState state) {
        if (closed || pending.get(attempt.group) != attempt) {
            return;
        }
        try {
            CompletableFuture.EXECUTOR.execute(
                    () -> {
                        if (closed || pending.get(attempt.group) != attempt) {
                            return;
                        }
                        try {
                            notifyMaster.accept(state);
                            pending.remove(attempt.group, attempt);
                        } catch (HazelcastOverloadException | RejectedExecutionException busy) {
                            retry(attempt, state, busy);
                        }
                    });
        } catch (RejectedExecutionException busy) {
            retry(attempt, state, busy);
        }
    }

    /** Invocation registration can fail before the normal cluster retry loop has a future. */
    private void retry(
            TaskGroupDeployment attempt, TaskExecutionState state, RuntimeException busy) {
        log.warn("Retrying terminal report for {} execution {}", attempt.group, attempt.id, busy);
        CompletableFuture.delayedExecutor(1, TimeUnit.SECONDS)
                .execute(() -> submit(attempt, state));
    }

    @Override
    public void close() {
        closed = true;
        pending.clear();
    }
}
