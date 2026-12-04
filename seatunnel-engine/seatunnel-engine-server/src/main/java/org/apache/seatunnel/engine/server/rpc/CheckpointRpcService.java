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
import org.apache.seatunnel.engine.cluster.rpc.RpcRegistry;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import java.util.Objects;

/**
 * Registers the checkpoint control surface in the engine RPC registry.
 *
 * <p>The handlers resolve the job master on every call, so a node that becomes coordinator after a
 * switch serves the methods without being re-registered.
 */
@Experimental
public final class CheckpointRpcService {

    private CheckpointRpcService() {}

    /**
     * Registers the checkpoint methods for one node.
     *
     * @param registry transport-neutral registry of the node
     * @param server server that owns the coordinator
     * @throws IllegalStateException when one of the methods is already registered
     */
    public static void register(RpcRegistry registry, SeaTunnelServer server) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(server, "server");
        registry.register(
                CheckpointRpc.CLOSE_IDLE_READER,
                request -> {
                    CheckpointRpc.JobTaskRequest decoded =
                            CheckpointRpc.decodeJobTaskRequest(request);
                    checkpointManager(server, decoded.getJobId())
                            .readyToCloseIdleTask(decoded.getTaskLocation());
                    return CheckpointRpc.encodeEmptyResponse();
                });
        registry.register(
                CheckpointRpc.LAST_CHECKPOINT_NOTIFY,
                request -> {
                    CheckpointRpc.JobTaskRequest decoded =
                            CheckpointRpc.decodeJobTaskRequest(request);
                    checkpointManager(server, decoded.getJobId())
                            .readyToClose(decoded.getTaskLocation());
                    return CheckpointRpc.encodeEmptyResponse();
                });
        registry.register(
                CheckpointRpc.SCHEMA_CHANGE_BEFORE,
                request -> {
                    TaskLocation location = CheckpointRpc.decodeTaskLocationRequest(request);
                    checkpointManager(server, location.getJobId())
                            .triggerSchemaChangeBeforeCheckpoint(location);
                    return CheckpointRpc.encodeEmptyResponse();
                });
        registry.register(
                CheckpointRpc.SCHEMA_CHANGE_AFTER,
                request -> {
                    TaskLocation location = CheckpointRpc.decodeTaskLocationRequest(request);
                    checkpointManager(server, location.getJobId())
                            .triggerSchemaChangeAfterCheckpoint(location);
                    return CheckpointRpc.encodeEmptyResponse();
                });
    }

    /**
     * Removes the checkpoint methods from one node.
     *
     * @param registry transport-neutral registry of the node
     */
    public static void unregister(RpcRegistry registry) {
        registry.unregister(CheckpointRpc.CLOSE_IDLE_READER);
        registry.unregister(CheckpointRpc.LAST_CHECKPOINT_NOTIFY);
        registry.unregister(CheckpointRpc.SCHEMA_CHANGE_BEFORE);
        registry.unregister(CheckpointRpc.SCHEMA_CHANGE_AFTER);
    }

    private static CheckpointManager checkpointManager(SeaTunnelServer server, long jobId) {
        return server.getCoordinatorService().getJobMaster(jobId).getCheckpointManager();
    }
}
