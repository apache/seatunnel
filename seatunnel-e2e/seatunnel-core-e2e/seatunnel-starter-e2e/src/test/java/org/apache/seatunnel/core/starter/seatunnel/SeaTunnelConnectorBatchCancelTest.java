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

package org.apache.seatunnel.core.starter.seatunnel;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.testcontainers.containers.Container;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK, EngineType.FLINK},
        disabledReason = "Only support for seatunnel")
@DisabledOnOs(OS.WINDOWS)
@Slf4j
public class SeaTunnelConnectorBatchCancelTest extends TestSuiteBase implements TestResource {

    @Override
    public void startUp() throws Exception {}

    @Override
    public void tearDown() throws Exception {}

    @TestTemplate
    public void task(TestContainer container) throws IOException, InterruptedException {
        // Start test task
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob("/batch_cancel_task_1.conf");
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                    return null;
                });
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob("/batch_cancel_task_2.conf");
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // Wait for the tasks to be listed by the client AND to report RUNNING instead of
        // waiting a fixed time: the job history lists jobs in CREATED/PENDING/SCHEDULED as
        // well, so being listed alone is not a RUNNING readiness signal and the cancel step
        // below must not race a still-starting job.
        AtomicReference<List<String>> runningJobIdRef = new AtomicReference<>();
        Awaitility.await()
                .atMost(60000, TimeUnit.MILLISECONDS)
                .pollInterval(2, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            List<String> listed = listBatchCancelJobIds(container);
                            Assertions.assertEquals(
                                    2, listed.size(), "Both batch cancel tasks should be listed");
                            for (String jobId : listed) {
                                Assertions.assertEquals(
                                        "RUNNING",
                                        jobStatus(container, jobId),
                                        "Job " + jobId + " should be RUNNING before cancel");
                            }
                            runningJobIdRef.set(listed);
                        });

        // Get the verified task ids (both listed and observed RUNNING)
        List<String> runningJobId = runningJobIdRef.get();
        Assertions.assertNotNull(runningJobId);
        Assertions.assertEquals(2, runningJobId.size());

        // Verify that the status is Running
        for (String jobId : runningJobId) {
            Assertions.assertEquals("RUNNING", jobStatus(container, jobId));
        }

        // Execute batch cancellation tasks
        String[] batchCancelCommand =
                Stream.concat(Arrays.stream(new String[] {"-can"}), runningJobId.stream())
                        .toArray(String[]::new);
        Assertions.assertEquals(0, container.executeBaseCommand(batchCancelCommand).getExitCode());

        // Verify whether the cancellation is successful
        for (String jobId : runningJobId) {
            Assertions.assertEquals("CANCELED", jobStatus(container, jobId));
        }
    }

    private String jobStatus(TestContainer container, String jobId)
            throws IOException, InterruptedException {
        Container.ExecResult execResult = container.executeBaseCommand(new String[] {"-j", jobId});
        Assertions.assertEquals(0, execResult.getExitCode(), execResult::getStderr);
        String stdout = execResult.getStdout();
        // The CLI writes diagnostic log lines alongside the job detail JSON.
        return stdout.lines()
                .map(String::strip)
                .filter(line -> line.startsWith("{"))
                .map(JsonUtils::parseObject)
                .filter(job -> jobId.equals(job.path("jobId").asText()))
                .filter(job -> job.path("jobStatus").isTextual())
                .map(job -> job.get("jobStatus").textValue())
                .findFirst()
                .orElseThrow(
                        () ->
                                new AssertionError(
                                        "No status returned for job " + jobId + ":\n" + stdout));
    }

    private List<String> listBatchCancelJobIds(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult = container.executeBaseCommand(new String[] {"-l"});
        String regex = "(\\d+)\\s+";
        Pattern pattern = Pattern.compile(regex);
        return Arrays.stream(execResult.getStdout().toString().split("\n"))
                .filter(s -> s.contains("batch_cancel_task"))
                .map(
                        s -> {
                            Matcher matcher = pattern.matcher(s);
                            return matcher.find() ? matcher.group(1) : null;
                        })
                .filter(jobId -> jobId != null)
                .collect(Collectors.toList());
    }
}
