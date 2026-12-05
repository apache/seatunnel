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

import org.apache.seatunnel.shade.org.eclipse.jetty.server.Server;

import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.server.EventService;
import org.apache.seatunnel.engine.server.JettyService;
import org.apache.seatunnel.engine.server.rest.service.LogService;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import com.hazelcast.internal.serialization.Data;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinator;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import org.apache.seatunnel.engine.server.observability.RealtimeMetricsService;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.config.YamlClientConfigBuilder;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;

/** Compiled against the original 3.1.0 distribution and run with the upgraded SDK. */
public final class LegacySdkProbe {
    public static void main(String[] args) throws Exception {
        // A released launcher links these methods before starting its own cluster member.
        MethodHandles.Lookup lookup = MethodHandles.publicLookup();
        lookup.findVirtual(SeaTunnelServer.class, "getTaskExecutionService",
                MethodType.methodType(TaskExecutionService.class));
        lookup.findConstructor(TaskExecutionService.class,
                MethodType.methodType(void.class, ClassLoaderService.class, NodeEngineImpl.class,
                        SeaTunnelEngineContext.class, EventService.class));
        lookup.findVirtual(TaskExecutionService.class, "deployTask",
                MethodType.methodType(TaskDeployState.class, Data.class));
        lookup.findVirtual(TaskExecutionService.class, "deployTask",
                MethodType.methodType(TaskDeployState.class, TaskGroupImmutableInformation.class));
        lookup.findVirtual(TaskExecutionService.class, "getNodeEngine",
                MethodType.methodType(NodeEngineImpl.class));
        lookup.findVirtual(TaskExecutionService.class, "getSeaTunnelConfig",
                MethodType.methodType(SeaTunnelConfig.class));
        lookup.findVirtual(JobMaster.class, "getCheckpointManager", MethodType.methodType(CheckpointManager.class));
        lookup.findVirtual(CheckpointManager.class, "getCheckpointCoordinator", MethodType.methodType(CheckpointCoordinator.class, int.class));
        lookup.findVirtual(CheckpointCoordinator.class, "notifyTaskStart", MethodType.methodType(InvocationFuture[].class));
        lookup.findConstructor(JettyService.class,
                MethodType.methodType(void.class, NodeEngineImpl.class, SeaTunnelConfig.class));
        lookup.findConstructor(LogService.class, MethodType.methodType(void.class, NodeEngineImpl.class));
        lookup.findVirtual(LogService.class, "allNodeLogFormatJson", MethodType.methodType(JsonArray.class, String.class));
        lookup.findVirtual(JettyService.class, "enableHttps",
                MethodType.methodType(void.class, Server.class, SeaTunnelConfig.class));
        lookup.findVirtual(JettyService.class, "createJettyServer", MethodType.methodType(void.class));
        lookup.findConstructor(RealtimeMetricsService.class,
                MethodType.methodType(void.class, NodeEngineImpl.class, CoordinatorService.class));
        lookup.findVirtual(SeaTunnelServer.class, "getRealtimeMetricsService",
                MethodType.methodType(RealtimeMetricsService.class));
        ClientConfig config = new YamlClientConfigBuilder(args[0]).build();
        try (SeaTunnelClient client = new SeaTunnelClient(config)) {
            if (client.getLogger() == null || !client.listJobStatus().contains(args[1])) {
                throw new AssertionError("The upgraded SDK did not return its logger and restored job");
            }
            JobConfig job = new JobConfig();
            job.setName("release-sdk-submission");
            ClientJobProxy submitted = client.createExecutionContext(
                    args[2], job, ConfigProvider.locateAndGetSeaTunnelConfig()).execute();
            JobStatus status = submitted.getJobStatus();
            while (status != JobStatus.RUNNING && !status.isEndState()) {
                Thread.sleep(200);
                status = submitted.getJobStatus();
            }
            if (status != JobStatus.RUNNING) {
                throw new AssertionError("Released SDK submission ended in " + status);
            }
            submitted.cancelJob();
            if (submitted.waitForJobCompleteV2().getStatus() != JobStatus.CANCELED) {
                throw new AssertionError("Released SDK could not cancel its running job");
            }
        }
    }
}
