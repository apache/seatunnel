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

package org.apache.seatunnel.engine.e2e;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.e2e.inputcompletion.InputCompletionSinkFactory;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/** Exercises input completion through real source tasks, barriers and sink tasks. */
@Isolated
class SinkInputCompletionIT {
    @ParameterizedTest
    @ValueSource(strings = {"complete", "fail", "cancel", "savepoint"})
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void terminalPathsRespectInputCompletion(String mode) throws Exception {
        boolean bounded = mode.equals("complete") || mode.equals("fail");
        Path configFile = Files.createTempFile("sink-input-completion-", ".conf");
        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl worker = null;
        SeaTunnelClient client = null;
        String clusterName = TestUtils.getClusterName("SinkInputCompletionIT_" + mode);
        DeployMode previousDeployMode = Common.getDeployMode();
        InputCompletionSinkFactory.reset();
        try {
            String config =
                    Files.readString(Path.of(TestUtils.getResource("sink_input_completion.conf")))
                            .replace("@MODE@", bounded ? "BATCH" : "STREAMING")
                            .replace("@ROWS@", bounded ? "1" : "1000000")
                            .replace("@FAIL@", Boolean.toString(mode.equals("fail")));
            Files.writeString(configFile, config);
            SeaTunnelConfig masterConfig = config(clusterName);
            master = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(config(clusterName));
            HazelcastInstanceImpl workerNode = worker;
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, workerNode.getCluster().getMembers().size()));
            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(clusterName);
            client = new SeaTunnelClient(clientConfig);
            ClientJobProxy job =
                    client.createExecutionContext(
                                    configFile.toString(), new JobConfig(), masterConfig)
                            .execute();
            JobStatus expected;
            if (bounded) {
                expected = mode.equals("fail") ? JobStatus.FAILED : JobStatus.FINISHED;
            } else {
                Awaitility.await()
                        .atMost(20, TimeUnit.SECONDS)
                        .untilAsserted(
                                () -> {
                                    Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
                                    Assertions.assertTrue(
                                            InputCompletionSinkFactory.WRITES.get() > 0);
                                    Assertions.assertTrue(
                                            InputCompletionSinkFactory.PREPARES.get() > 0);
                                });
                Assertions.assertEquals(0, InputCompletionSinkFactory.FINISHES.get());
                if (mode.equals("cancel")) {
                    job.cancelJob();
                    expected = JobStatus.CANCELED;
                } else {
                    client.savePointJob(job.getJobId());
                    expected = JobStatus.SAVEPOINT_DONE;
                }
            }
            Awaitility.await()
                    .atMost(20, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertEquals(expected, job.getJobStatus()));
            Awaitility.await()
                    .atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            InputCompletionSinkFactory.CLOSES.get() > 0));
            Assertions.assertEquals(bounded ? 1 : 0, InputCompletionSinkFactory.FINISHES.get());
            Assertions.assertEquals(
                    mode.equals("complete") ? 1 : 0,
                    InputCompletionSinkFactory.FINAL_PREPARES.get());
        } finally {
            Common.setDeployMode(previousDeployMode);
            if (client != null) {
                client.close();
            }
            if (worker != null) {
                worker.shutdown();
            }
            if (master != null) {
                master.shutdown();
            }
            Files.deleteIfExists(configFile);
        }
    }

    private SeaTunnelConfig config(String clusterName) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(clusterName);
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        return config;
    }
}
