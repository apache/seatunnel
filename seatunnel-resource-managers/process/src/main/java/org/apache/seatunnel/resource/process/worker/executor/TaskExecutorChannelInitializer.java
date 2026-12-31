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

import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelInitializer;
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelPipeline;
import org.apache.seatunnel.resource.process.task.TaskCommands;
import org.apache.seatunnel.resource.process.task.TaskFlowControlHandler;
import org.apache.seatunnel.resource.process.task.message.OperationCall;

/** Decode the worker protocol at the boundary and pass typed commands to the executor. */
final class TaskExecutorChannelInitializer implements IpcChannelInitializer {
    private final TaskExecutorEndpoint executor;
    private final IpcSettings settings;

    TaskExecutorChannelInitializer(TaskExecutorEndpoint executor, IpcSettings settings) {
        this.settings = settings;
        this.executor = executor;
    }

    /**
     * Registers only commands accepted by the child JVM. Checkpoint callbacks and ordinary
     * invocations share operation decoding but run on separate dispatch lanes.
     *
     * @param pipeline connection to the owning worker
     */
    @Override
    public void initChannel(IpcChannelPipeline pipeline) {
        pipeline.addLast(new TaskFlowControlHandler(Runtime.getRuntime().maxMemory(), settings))
                .addLast(TaskCommands.READY, executor::initialize)
                .addLast(TaskCommands.DEPLOY, executor::deploy)
                .addLast(TaskCommands.INVOKE, this::invoke)
                .addLast(TaskCommands.CHECKPOINT_CALLBACK, this::invoke)
                .addLast(
                        TaskCommands.CANCEL,
                        attempt -> executor.cancel(attempt.getGroup(), attempt.getExecutionId()))
                .addLast(
                        TaskCommands.CLEAN,
                        attempt -> executor.clean(attempt.getGroup(), attempt.getExecutionId()))
                .addLast(TaskCommands.SHUTDOWN, ignored -> executor.stop());
    }

    private Object invoke(OperationCall call) throws Exception {
        return executor.invoke(call.getOperation(), call.getAddress());
    }
}
