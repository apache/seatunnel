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

import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.diagnostic.WorkerResourceSnapshot;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.rest.service.BaseService;
import org.apache.seatunnel.engine.server.rest.service.PendingJobsService;
import org.apache.seatunnel.engine.server.rest.service.WorkerResourceService;
import org.apache.seatunnel.engine.server.rest.servlet.PendingJobsServlet;
import org.apache.seatunnel.engine.server.rest.servlet.WorkerResourceServlet;
import org.apache.seatunnel.shade.com.typesafe.config.Config;

import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;

/** Compiled once against the released server, then run unchanged on the current distribution. */
public final class LegacyRestResourceProbe extends BaseService {
    private LegacyRestResourceProbe() {
        super(null);
    }

    public static void main(String[] args) throws Exception {
        LegacyRestResourceProbe probe = new LegacyRestResourceProbe();
        probe.verify();
        new PendingJobsService(null);
        new PendingJobsServlet(null);
        new WorkerResourceService(null);
        new WorkerResourceServlet(null);
    }

    private void verify() throws Exception {
        if (nodeEngine != null
                || !metricsToJsonObject(Collections.singletonMap("qps", new BigDecimal("0.010")))
                        .getString("qps", "").equals("0.010")
                || !"?mode=full".equals(mapToUrlParams(Collections.singletonMap("mode", "full")))
                || requestHandle("{\"limit\":2}".getBytes(StandardCharsets.UTF_8)).get("limit").asInt() != 2) {
            throw new AssertionError("The published REST helpers returned a different result");
        }
        // These methods require a live member. Link every descriptor here, including its released
        // return type; the two-member REST tests exercise their coordinator and worker handlers.
        MethodHandles.Lookup lookup = MethodHandles.lookup();
        lookup.findVirtual(BaseService.class, "getSeaTunnelServer",
                MethodType.methodType(SeaTunnelServer.class, boolean.class));
        lookup.findVirtual(BaseService.class, "convertToJson",
                MethodType.methodType(JsonObject.class, JobInfo.class, long.class));
        lookup.findVirtual(BaseService.class, "convertToJson",
                MethodType.methodType(JsonObject.class, JobInfo.class, long.class, boolean.class));
        lookup.findVirtual(BaseService.class, "getJobInfoJson",
                MethodType.methodType(JsonObject.class, JobHistoryService.JobState.class, String.class, JobDAGInfo.class));
        lookup.findVirtual(BaseService.class, "handleStopJob",
                MethodType.methodType(void.class, Map.class, SeaTunnelServer.class, Node.class));
        lookup.findVirtual(BaseService.class, "submitJobInternal",
                MethodType.methodType(JsonObject.class, Config.class, Map.class, SeaTunnelServer.class, Node.class));
        lookup.findVirtual(BaseService.class, "getSystemMonitoringInformationJsonValues",
                MethodType.methodType(JsonArray.class));
        WorkerProbe.verifyHook();
        retainRunningJobDagJsonCache();
        releaseRunningJobDagJsonCache();
    }

    private static final class WorkerProbe extends WorkerResourceService {
        private WorkerProbe() {
            super(null);
        }

        static void verifyHook() throws Exception {
            MethodHandles.lookup().findVirtual(WorkerProbe.class, "invokeOnMaster",
                    MethodType.methodType(WorkerResourceSnapshot.class, Address.class));
        }
    }
}
