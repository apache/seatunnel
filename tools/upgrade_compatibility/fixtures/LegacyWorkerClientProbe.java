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

import org.apache.seatunnel.engine.client.SeaTunnelHazelcastClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.config.YamlClientConfigBuilder;
import com.hazelcast.client.impl.clientside.ClientMessageDecoder;
import com.hazelcast.client.impl.protocol.ClientMessage;
import com.hazelcast.cluster.Member;

import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;

/** Submits a released SDK job to the worker's UUID and checks the released status and DAG replies. */
public final class LegacyWorkerClientProbe extends SeaTunnelHazelcastClient {
    private final UUID worker;

    private LegacyWorkerClientProbe(ClientConfig config, int port) {
        super(config);
        worker = getHazelcastInstance().getCluster().getMembers().stream()
                .filter(member -> member.getAddress().getPort() == port)
                .map(Member::getUuid)
                .findFirst().orElseThrow(() -> new AssertionError("No worker on port " + port));
    }

    @Override
    public <S> S requestOnMasterAndDecodeResponse(ClientMessage request,
            Function<ClientMessage, Object> decoder) {
        return requestAndDecodeResponse(worker, request, decoder);
    }

    @Override
    public <T> PassiveCompletableFuture<T> requestOnMasterAndGetCompletableFuture(
            ClientMessage request, ClientMessageDecoder<?> decoder) {
        return requestAndGetCompletableFuture(worker, request, decoder);
    }

    @Override
    public PassiveCompletableFuture<Void> requestOnMasterAndGetCompletableFuture(ClientMessage request) {
        return requestAndGetCompletableFuture(worker, request);
    }

    public static void main(String[] args) throws Exception {
        ClientConfig cluster = new YamlClientConfigBuilder(args[0]).build();
        LegacyWorkerClientProbe client = new LegacyWorkerClientProbe(cluster, Integer.parseInt(args[1]));
        try {
            JobConfig config = new JobConfig();
            config.setName("released-sdk-through-worker");
            ClientJobProxy job = new ClientJobExecutionEnvironment(config, args[2],
                    Collections.emptyList(), client, ConfigProvider.locateAndGetSeaTunnelConfig(),
                    Long.valueOf(args[3])).execute();
            if (job.waitForJobCompleteV2().getStatus() != JobStatus.FINISHED
                    || job.getJobStatus() != JobStatus.FINISHED) {
                throw new AssertionError("Forwarded submission did not finish: " + job.getJobId());
            }
            JobClient queries = new JobClient(client);
            String jobId = Long.toString(job.getJobId());
            JobDAGInfo dag = queries.getJobInfo(job.getJobId());
            if (!queries.listJobStatus(false).contains(jobId)
                    || dag.getJobId() != job.getJobId()
                    || !jobId.equals(dag.toJsonObject().getString("jobId", ""))) {
                throw new AssertionError("Wrong list or DAG reply for " + job.getJobId());
            }
            long missing = -Math.abs(job.getJobId());
            try {
                queries.getJobInfo(missing);
                throw new AssertionError("Missing job unexpectedly returned: " + missing);
            } catch (SeaTunnelEngineException failure) {
                Throwable wrapper = failure.getCause();
                if (!(wrapper instanceof ExecutionException)
                        || !(wrapper.getCause() instanceof JobNotFoundException)
                        || !("Job " + missing + " not found").equals(wrapper.getCause().getMessage())) {
                    throw new AssertionError("Changed missing-job failure", failure);
                }
            }
        } finally {
            client.shutdown();
        }
    }
}
