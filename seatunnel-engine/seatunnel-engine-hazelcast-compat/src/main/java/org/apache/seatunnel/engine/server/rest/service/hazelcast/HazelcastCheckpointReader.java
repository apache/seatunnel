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

package org.apache.seatunnel.engine.server.rest.service.hazelcast;

import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointReader;
import org.apache.seatunnel.engine.server.operation.GetCheckpointHistoryOperation;
import org.apache.seatunnel.engine.server.operation.GetCheckpointOverviewOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.List;
import java.util.Optional;

/** Reads coordinator-local monitor data from a remote member over the 3.1.0 protocol. */
final class HazelcastCheckpointReader implements CheckpointReader {
    private final NodeEngineImpl nodeEngine;

    HazelcastCheckpointReader(NodeEngineImpl nodeEngine) {
        this.nodeEngine = nodeEngine;
    }

    @Override
    public Optional<CheckpointOverview> getOverview(long jobId) {
        Object response =
                NodeEngineUtil.sendOperationToMasterNode(
                                nodeEngine, new GetCheckpointOverviewOperation(jobId))
                        .join();
        return Optional.ofNullable(nodeEngine.getSerializationService().toObject(response));
    }

    @Override
    public List<CheckpointHistoryEntry> getHistory(
            long jobId, Integer pipelineId, int limit, CheckpointStatus status) {
        Object response =
                NodeEngineUtil.sendOperationToMasterNode(
                                nodeEngine,
                                new GetCheckpointHistoryOperation(
                                        jobId,
                                        pipelineId,
                                        limit,
                                        status == null ? -1 : status.ordinal()))
                        .join();
        return nodeEngine.getSerializationService().toObject(response);
    }
}
