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

package org.apache.seatunnel.engine.server.observability;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.operationservice.Operation;
import lombok.Getter;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Reads realtime observability snapshots on the master node.
 *
 * <p>Used by {@code RealtimeMetricsServlet} to forward requests that land on a worker or standby
 * node to the current master, where {@link RealtimeMetricsService} aggregates the metric windows.
 */
@Getter
public class GetRealtimeMetricsOperation extends Operation implements IdentifiedDataSerializable {

    /**
     * Sentinel value used for {@link #jobId} and {@link #windowMs} when targeting the cluster-wide
     * {@link RealtimeMetricsService#ENDPOINT_JOBS} list endpoint, where neither parameter applies.
     */
    public static final long UNUSED_PARAM = -1L;

    /**
     * Serialized route selector ({@link RealtimeMetricsService#ENDPOINT_JOBS}, {@link
     * RealtimeMetricsService#ENDPOINT_EDGES}, or {@link RealtimeMetricsService#ENDPOINT_VERTICES}).
     */
    private String endpoint;

    /**
     * Serialized target job ID for job-scoped endpoints ({@code edges} and {@code vertices}); set
     * to {@link #UNUSED_PARAM} ({@code -1L}) for {@code jobs}.
     */
    private long jobId;

    /**
     * Serialized clamped lookback window in milliseconds for {@code edges} and {@code vertices};
     * set to {@link #UNUSED_PARAM} ({@code -1L}) for {@code jobs}.
     */
    private long windowMs;

    /**
     * Execution-scoped result populated on the receiving master during {@link #run()} and returned
     * to Hazelcast through {@link #getResponse()}. Not part of the request wire format in {@link
     * #writeInternal}/{@link #readInternal}; {@code null} indicates realtime metrics are disabled
     * on the master.
     */
    private Map<String, Object> response;

    public GetRealtimeMetricsOperation() {}

    public GetRealtimeMetricsOperation(String endpoint, long jobId, long windowMs) {
        this.endpoint = endpoint;
        this.jobId = jobId;
        this.windowMs = windowMs;
    }

    @Override
    public void run() throws Exception {
        SeaTunnelServer server = getService();
        response = executeOnMaster(server, endpoint, jobId, windowMs);
    }

    /**
     * Executes a realtime metrics read on the active master server.
     *
     * @return the JSON-serializable response map, or {@code null} when realtime metrics are
     *     disabled on the master
     */
    public static Map<String, Object> executeOnMaster(
            SeaTunnelServer server, String endpoint, long jobId, long windowMs) {
        RealtimeMetricsService service = server.getRealtimeMetricsService();
        if (service == null) {
            return null;
        }
        if (endpoint == null) {
            return Collections.emptyMap();
        }
        switch (endpoint) {
            case RealtimeMetricsService.ENDPOINT_JOBS:
                Map<String, Object> out = new HashMap<>();
                out.put("jobs", service.listJobs());
                out.put("collector", service.getCollectorStatus());
                return out;
            case RealtimeMetricsService.ENDPOINT_EDGES:
                return service.getJobEdges(jobId, windowMs);
            case RealtimeMetricsService.ENDPOINT_VERTICES:
                return service.getJobVertices(jobId, windowMs);
            default:
                return Collections.emptyMap();
        }
    }

    @Override
    public Object getResponse() {
        return response;
    }

    @Override
    public int getFactoryId() {
        return ResourceDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return ResourceDataSerializerHook.GET_REALTIME_METRICS_TYPE;
    }

    @Override
    public String getServiceName() {
        return SeaTunnelServer.SERVICE_NAME;
    }

    @Override
    protected void writeInternal(ObjectDataOutput out) throws IOException {
        super.writeInternal(out);
        out.writeString(endpoint);
        out.writeLong(jobId);
        out.writeLong(windowMs);
    }

    @Override
    protected void readInternal(ObjectDataInput in) throws IOException {
        super.readInternal(in);
        endpoint = in.readString();
        jobId = in.readLong();
        windowMs = in.readLong();
    }
}
