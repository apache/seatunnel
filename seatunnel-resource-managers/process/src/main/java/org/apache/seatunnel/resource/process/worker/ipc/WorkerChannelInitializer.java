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

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelInitializer;
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelPipeline;
import org.apache.seatunnel.resource.process.ipc.protocol.InboundFrame;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcReply;
import org.apache.seatunnel.resource.process.task.TaskCommands;
import org.apache.seatunnel.resource.process.task.TaskFlowControlHandler;
import org.apache.seatunnel.resource.process.worker.lifecycle.TaskExecutorProcess;

import com.hazelcast.spi.impl.NodeEngineImpl;

import java.io.IOException;

/** Installs the parent endpoints once, with ownership validation ahead of every handler. */
final class WorkerChannelInitializer implements IpcChannelInitializer {
    private final long jobId;
    private final SeaTunnelServer server;
    private final NodeEngineImpl node;
    private final TaskExecutorProcess worker;
    private final TaskIpcListener listener;

    WorkerChannelInitializer(
            long jobId,
            SeaTunnelServer server,
            TaskExecutorProcess worker,
            TaskIpcListener listener) {
        this.jobId = jobId;
        this.server = server;
        this.node = server.getNodeEngine();
        this.worker = worker;
        this.listener = listener;
    }

    /**
     * Installs outbound flow control and the inbound ownership guard before the worker's lease,
     * operation, reporting and state handlers. Only the selected handler reads the payload.
     *
     * @param pipeline connection dedicated to this job allocation
     */
    @Override
    public void initChannel(IpcChannelPipeline pipeline) {
        WorkerOperationHandler operations =
                new WorkerOperationHandler(jobId, node, worker.getChannel());
        WorkerReportHandler reports = new WorkerReportHandler(jobId, server, listener);
        WorkerStateHandler state =
                new WorkerStateHandler(jobId, server.getEngineContext().getStateStores());

        pipeline.addLast(
                        new TaskFlowControlHandler(
                                worker.getHeapBytes(), worker.getChannel().settings()))
                .addLast(this::checkOwner)
                .addLast(TaskCommands.LEASE, this::renewLease)
                .addLast(TaskCommands.MASTER, operations::sendToMaster)
                .addLast(TaskCommands.CHECKPOINT_MASTER, operations::sendToMaster)
                .addLast(TaskCommands.FINAL_BARRIER, state::acceptsFinalBarrier)
                .addLast(TaskCommands.MEMBER, operations::sendToMember)
                .addLast(TaskCommands.STATUS, reports::reportStatus)
                .addLast(TaskCommands.EVENT, reports::reportEvent)
                .addLast(TaskCommands.FINAL_METRICS, reports::reportFinalMetrics)
                .addLast(TaskCommands.REPORT, reports::reportMetrics)
                .addLast(TaskCommands.ENDED, reports::taskEnded)
                .addLast(TaskCommands.METRICS, state::restoreMetrics)
                .addLast(TaskCommands.INITIALIZE, state::initializeCounter)
                .addLast(TaskCommands.GET, state::getCounter)
                .addLast(TaskCommands.ADD, state::addCounter)
                .addLast(TaskCommands.SET, state::setCounter)
                .addLast(TaskCommands.REMOVE, state::removeCounter);
    }

    /** Rejects traffic from a retiring executor before deserializing the command payload. */
    private IpcReply<?> checkOwner(IpcChannelHandlerContext ctx, InboundFrame message)
            throws Exception {
        if (!listener.isCurrent()) {
            throw new IOException("Stale executor for job " + jobId);
        }
        return ctx.fireChannelRead(message);
    }

    /** Extends the child lease and tells the executor whether its parent is still running. */
    private Boolean renewLease(Void ignored) {
        if (!node.isRunning() || !listener.renewOwnership()) {
            return false;
        }
        worker.renewLease();
        return true;
    }
}
