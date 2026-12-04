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

package org.apache.seatunnel.engine.server.rest.service;

import com.hazelcast.spi.impl.NodeEngineImpl;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.checkpoint.InProgressCheckpoint;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.operation.GetCheckpointHistoryOperation;
import org.apache.seatunnel.engine.server.operation.GetCheckpointOverviewOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

public class CheckpointMonitorRestService extends BaseService {

    public CheckpointMonitorRestService(NodeEngineImpl nodeEngine) {
        super(nodeEngine);
    }

    public ObjectNode getOverview(long jobId) {
        // `generatedAt` is stamped while the response is being built, so a
        // client can work out how old an in-progress checkpoint is from this
        // response alone. It is deliberately not the same thing as
        // `updatedAt` below: that one is the time of the last recorded
        // checkpoint event, so while a checkpoint hangs waiting for its last
        // subtask it stops advancing, and subtracting a trigger timestamp
        // from it would make a stalled checkpoint look seconds old forever.
        //
        // Added outside the block below so it is present even when there is
        // no overview to report, which is also the case where a client most
        // needs to know the answer came from a live server.
        ObjectNode result = JsonUtils.createObjectNode();
        result.put("jobId", String.valueOf(jobId));
        result.put("generatedAt", System.currentTimeMillis());
        Optional<CheckpointOverview> overview;
        if (readFromActiveCoordinator()) {
            Object response =
                    NodeEngineUtil.sendOperationToMasterNode(
                                    nodeEngine, new GetCheckpointOverviewOperation(jobId))
                            .join();
            overview = Optional.ofNullable(nodeEngine.getSerializationService().toObject(response));
        } else {
            CheckpointMonitorService monitorService = getMonitorService();
            overview =
                    monitorService == null ? Optional.empty() : monitorService.getOverview(jobId);
        }
        overview.ifPresent(
                snapshot -> {
                    result.put("updatedAt", snapshot.getUpdatedAt());
                    ArrayNode pipelines = JsonUtils.createArrayNode();
                    for (Map.Entry<Integer, PipelineCheckpointOverview> entry :
                            snapshot.getPipelines().entrySet()) {
                        pipelines.add(pipelineOverviewToJson(entry.getKey(), entry.getValue()));
                    }
                    result.set("pipelines", pipelines);
                });
        return result;
    }

    public ArrayNode getHistory(
            long jobId, Integer pipelineId, int limit, CheckpointStatus status) {
        ArrayNode result = JsonUtils.createArrayNode();
        List<CheckpointHistoryEntry> entries;
        if (readFromActiveCoordinator()) {
            Object response =
                    NodeEngineUtil.sendOperationToMasterNode(
                                    nodeEngine,
                                    new GetCheckpointHistoryOperation(
                                            jobId,
                                            pipelineId,
                                            limit,
                                            status == null ? -1 : status.ordinal()))
                            .join();
            entries = nodeEngine.getSerializationService().toObject(response);
        } else {
            CheckpointMonitorService monitorService = getMonitorService();
            entries =
                    monitorService == null
                            ? Collections.emptyList()
                            : monitorService.getHistory(jobId, pipelineId, limit, status);
        }
        entries.forEach(
                entry ->
                        result.add(
                                checkpointHistoryToJson(
                                        entry.getPipelineId(), entry.getCheckpointInfo())));
        return result;
    }

    private boolean readFromActiveCoordinator() {
        SeaTunnelServer local = getSeaTunnelServer(false);
        return local != null && local.usesLocalCheckpointOverview() && !local.isMasterNode();
    }

    private CheckpointMonitorService getMonitorService() {
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(true);
        if (seaTunnelServer == null) {
            seaTunnelServer = getSeaTunnelServer(false);
        }
        return seaTunnelServer.getCheckpointMonitorService();
    }

    private ObjectNode pipelineOverviewToJson(int pipelineId, PipelineCheckpointOverview overview) {
        ObjectNode object = JsonUtils.createObjectNode();
        object.put("pipelineId", pipelineId);
        ObjectNode counts = JsonUtils.createObjectNode();
        counts.put("triggered", overview.getCounts().getTriggered());
        counts.put("completed", overview.getCounts().getCompleted());
        counts.put("failed", overview.getCounts().getFailed());
        counts.put("inProgress", overview.getCounts().getInProgress());
        counts.put("restored", overview.getCounts().getRestored());
        object.set("counts", counts);
        object.set("latestCompleted", checkpointInfoToJson(overview.getLatestCompleted()));
        object.set("latestFailed", checkpointInfoToJson(overview.getLatestFailed()));
        object.set("latestSavepoint", checkpointInfoToJson(overview.getLatestSavepoint()));

        ArrayNode inProgress = JsonUtils.createArrayNode();
        for (InProgressCheckpoint checkpoint : overview.getInProgress()) {
            ObjectNode cp = JsonUtils.createObjectNode();
            cp.put("checkpointId", checkpoint.getCheckpointId());
            cp.put(
                    "checkpointType",
                    checkpoint.getCheckpointType() == null
                            ? null
                            : checkpoint.getCheckpointType().getName());
            cp.put("triggerTimestamp", checkpoint.getTriggerTimestamp());
            cp.put("acknowledged", checkpoint.getAcknowledgedSubtasks());
            cp.put("total", checkpoint.getTotalSubtasks());
            inProgress.add(cp);
        }
        object.set("inProgress", inProgress);

        ArrayNode history = JsonUtils.createArrayNode();
        overview.getHistory()
                .forEach(
                        entry ->
                                history.add(
                                        checkpointHistoryToJson(
                                                pipelineId, entry.getCheckpointInfo())));
        object.set("history", history);
        return object;
    }

    private ObjectNode checkpointHistoryToJson(int pipelineId, CheckpointInfo info) {
        ObjectNode obj = JsonUtils.createObjectNode();
        obj.put("pipelineId", pipelineId);
        obj.set("checkpoint", checkpointInfoToJson(info));
        return obj;
    }

    private ObjectNode checkpointInfoToJson(CheckpointInfo info) {
        if (info == null) {
            return JsonUtils.createObjectNode();
        }
        ObjectNode object = JsonUtils.createObjectNode();
        object.put("checkpointId", info.getCheckpointId());
        object.put(
                "checkpointType",
                info.getCheckpointType() == null ? null : info.getCheckpointType().getName());
        object.put("status", info.getStatus() == null ? null : info.getStatus().name());
        object.put("triggerTimestamp", info.getTriggerTimestamp());
        if (info.getCompletedTimestamp() != null) {
            object.put("completedTimestamp", info.getCompletedTimestamp());
        }
        if (info.getDurationMillis() != null) {
            object.put("durationMillis", info.getDurationMillis());
        }
        object.put("stateSize", info.getStateSize());
        if (info.getFailureReason() != null) {
            object.put("failureReason", info.getFailureReason());
        }
        return object;
    }
}
