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

import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.common.statestore.AuthoritativeStateStores;
import org.apache.seatunnel.engine.server.common.statestore.AuxiliaryStateStores;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.resource.process.ipc.JobProcessChannel;
import org.apache.seatunnel.resource.process.task.TaskCommands;
import org.apache.seatunnel.resource.process.task.message.CounterUpdate;
import org.apache.seatunnel.resource.process.task.message.FinalBarrierRequest;
import org.apache.seatunnel.resource.process.task.message.TaskAttemptId;

/** Task code may access its counters, but the control-plane stores stay on the parent. */
final class TaskStateStores implements EngineStateStores, CounterStateStore<String> {
    private final JobProcessChannel channel;

    TaskStateStores(JobProcessChannel channel) {
        this.channel = channel;
    }

    /** Ask the parent to validate ownership without exposing its mutable state to the child. */
    boolean acceptsFinalBarrier(TaskGroupContext context, CheckpointBarrier barrier) {
        TaskGroupLocation group = context.getTaskGroup().getTaskGroupLocation();
        FinalBarrierRequest request =
                new FinalBarrierRequest(
                        new TaskAttemptId(group, context.getExecutionId()), barrier.getTimestamp());
        return channel.request(TaskCommands.FINAL_BARRIER, request).join();
    }

    @Override
    public CounterStateStore<String> errorHandlerCounterStore() {
        return this;
    }

    @Override
    public AuthoritativeStateStores authoritative() {
        throw new UnsupportedOperationException("Control state belongs to the worker");
    }

    @Override
    public AuxiliaryStateStores auxiliary() {
        throw new UnsupportedOperationException("Auxiliary state belongs to the worker");
    }

    @Override
    public void close() {
        // The parent owns both the channel and the backing stores.
    }

    @Override
    public boolean initializeIfAbsent(String key, long value) {
        return channel.request(TaskCommands.INITIALIZE, new CounterUpdate(key, value)).join();
    }

    @Override
    public Long get(String key) {
        return channel.request(TaskCommands.GET, key).join();
    }

    @Override
    public Long incrementAndGet(String key) {
        return addAndGet(key, 1);
    }

    @Override
    public Long addAndGet(String key, long delta) {
        return channel.request(TaskCommands.ADD, new CounterUpdate(key, delta)).join();
    }

    @Override
    public void set(String key, long value) {
        channel.request(TaskCommands.SET, new CounterUpdate(key, value)).join();
    }

    @Override
    public void remove(String key) {
        channel.request(TaskCommands.REMOVE, key).join();
    }
}
