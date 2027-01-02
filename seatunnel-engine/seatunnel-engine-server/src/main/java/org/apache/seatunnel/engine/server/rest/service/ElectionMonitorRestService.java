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

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.ActivationRecord;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.ElectionEvent;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.ElectionEventType;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.ElectionOverviewSnapshot;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.InProgressElection;
import org.apache.seatunnel.engine.server.observability.election.ElectionMonitorService.JobRestoreRecord;

import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.List;

public class ElectionMonitorRestService extends BaseService {

    public ElectionMonitorRestService(NodeEngineImpl nodeEngine) {
        super(nodeEngine);
    }

    public JsonObject getOverview() {
        JsonObject result = new JsonObject();
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(false);
        if (seaTunnelServer == null || seaTunnelServer.getElectionMonitorService() == null) {
            return result;
        }
        ElectionOverviewSnapshot snapshot =
                seaTunnelServer.getElectionMonitorService().getOverview();
        result.add("generatedAt", snapshot.getGeneratedAt());
        result.add("activeMasterCount", snapshot.getActiveMasterCount());
        result.add("totalMasterCount", snapshot.getTotalMasterCount());
        result.add("coordinatorActive", snapshot.isCoordinatorActive());
        addNullableString(result, "masterAddress", snapshot.getMasterAddress());
        result.add("masterChanges", snapshot.getMasterChanges());
        result.add("latestActivation", activationRecordToJson(snapshot.getLatestActivation()));
        result.add("latestJobRestore", jobRestoreRecordToJson(snapshot.getLatestJobRestore()));
        result.add("inProgress", inProgressToJson(snapshot.getInProgress()));

        JsonArray history = new JsonArray();
        snapshot.getHistory().forEach(event -> history.add(electionEventToJson(event)));
        result.add("history", history);
        return result;
    }

    public JsonArray getHistory(int limit, ElectionEventType eventType) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive: " + limit);
        }
        JsonArray result = new JsonArray();
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(false);
        if (seaTunnelServer == null || seaTunnelServer.getElectionMonitorService() == null) {
            return result;
        }
        List<ElectionEvent> events =
                seaTunnelServer.getElectionMonitorService().getHistory(limit, eventType);
        events.forEach(event -> result.add(electionEventToJson(event)));
        return result;
    }

    private JsonObject activationRecordToJson(ActivationRecord record) {
        if (record == null) {
            return new JsonObject();
        }
        JsonObject object =
                new JsonObject()
                        .add("status", record.getStatus().name())
                        .add("startTimestamp", record.getStartTimestamp())
                        .add("completedTimestamp", record.getCompletedTimestamp())
                        .add("durationMillis", record.getDurationMillis());
        if (record.getFailureCode() != null) {
            object.add("failureCode", record.getFailureCode().name());
        }
        if (record.getFailureReason() != null) {
            object.add("failureReason", record.getFailureReason());
        }
        return object;
    }

    private JsonObject jobRestoreRecordToJson(JobRestoreRecord record) {
        if (record == null) {
            return new JsonObject();
        }
        JsonObject object =
                new JsonObject()
                        .add("status", record.getStatus().name())
                        .add("startTimestamp", record.getStartTimestamp())
                        .add("completedTimestamp", record.getCompletedTimestamp())
                        .add("durationMillis", record.getDurationMillis())
                        .add("restoredJobCount", record.getRestoredJobCount())
                        .add("failedJobCount", record.getFailedJobCount());
        if (record.getFailureCode() != null) {
            object.add("failureCode", record.getFailureCode().name());
        }
        if (record.getFailureReason() != null) {
            object.add("failureReason", record.getFailureReason());
        }
        return object;
    }

    private JsonObject inProgressToJson(InProgressElection inProgress) {
        JsonObject object =
                new JsonObject()
                        .add("activating", inProgress.isActivating())
                        .add("jobRestoring", inProgress.isJobRestoring());
        if (inProgress.isActivating() && inProgress.getActivationStartTimestamp() > 0L) {
            object.add("activationStartTimestamp", inProgress.getActivationStartTimestamp());
        }
        if (inProgress.isJobRestoring() && inProgress.getJobRestoreStartTimestamp() > 0L) {
            object.add("jobRestoreStartTimestamp", inProgress.getJobRestoreStartTimestamp());
        }
        return object;
    }

    private JsonObject electionEventToJson(ElectionEvent event) {
        JsonObject object =
                new JsonObject()
                        .add("eventType", event.getEventType().name())
                        .add("timestamp", event.getTimestamp());
        if (event.getPreviousMasterAddress() != null) {
            object.add("previousMasterAddress", event.getPreviousMasterAddress());
        }
        if (event.getMasterAddress() != null) {
            object.add("masterAddress", event.getMasterAddress());
        }
        if (event.getDurationMillis() != null) {
            object.add("durationMillis", event.getDurationMillis());
        }
        if (event.getRestoredJobCount() != null) {
            object.add("restoredJobCount", event.getRestoredJobCount());
        }
        if (event.getFailedJobCount() != null) {
            object.add("failedJobCount", event.getFailedJobCount());
        }
        if (event.getFailureCode() != null) {
            object.add("failureCode", event.getFailureCode().name());
        }
        if (event.getFailureReason() != null) {
            object.add("failureReason", event.getFailureReason());
        }
        return object;
    }

    private static void addNullableString(JsonObject object, String name, String value) {
        if (value == null) {
            object.add(name, Json.NULL);
        } else {
            object.add(name, value);
        }
    }
}
