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

package org.apache.seatunnel.engine.e2e.telemetry;

import org.apache.seatunnel.e2e.common.container.seatunnel.SeaTunnelContainer;
import org.apache.seatunnel.e2e.common.util.ContainerUtil;
import org.apache.seatunnel.e2e.common.util.MavenJarUtil;
import org.apache.seatunnel.engine.server.rest.RestConstant;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerLoggerFactory;
import org.testcontainers.utility.MountableFile;

import io.restassured.response.Response;
import io.restassured.response.ValidatableResponse;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.restassured.RestAssured.given;
import static org.apache.seatunnel.e2e.common.util.ContainerUtil.PROJECT_ROOT_PATH;
import static org.apache.seatunnel.engine.server.rest.RestConstant.CONTEXT_PATH;
import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.not;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.matchesRegex;
import static org.hamcrest.Matchers.not;

public class MasterWorkerClusterSeaTunnelWithTelemetryIT extends SeaTunnelContainer {

    private GenericContainer<?> secondServer;

    private GenericContainer<?> standbyMaster;

    private final Network NETWORK = Network.newNetwork();

    private static final String jobName = "test测试";
    private static final String paramJobName = "param_test测试";

    private static final String http = "http://";

    private static final String colon = ":";

    private static final String confFile = "/fakesource_to_console.conf";

    private static final Path binPath = Paths.get(SEATUNNEL_HOME, "bin", SERVER_SHELL);
    private static final Path config = Paths.get(SEATUNNEL_HOME, "config");

    private static final String CLUSTER_HEALTH_METRIC_PREFIX = "seatunnel_engine_cluster_";

    private static final String[] CLUSTER_HEALTH_METRICS = {
        "seatunnel_engine_cluster_safe",
        "seatunnel_engine_cluster_member_count",
        "seatunnel_engine_cluster_partition_migration_in_progress",
        "seatunnel_engine_cluster_master_change_total",
        "seatunnel_engine_cluster_member_join_total",
        "seatunnel_engine_cluster_member_leave_total",
        "seatunnel_engine_cluster_last_master_change_timestamp_ms",
        "seatunnel_engine_cluster_last_member_join_timestamp_ms",
        "seatunnel_engine_cluster_last_member_leave_timestamp_ms"
    };

    @Test
    public void testSubmitJobs() throws InterruptedException {
        testGetMetrics(server, "seatunnel", true);
        testGetMetrics(secondServer, "seatunnel", false);
    }

    /**
     * The cluster health metrics are exported by the active master only, from the tally that master
     * keeps itself. A standby master must not export them, and once the active master stops it must
     * export the master change and the member leave it observed.
     */
    @Test
    public void testClusterHealthMetricsFollowActiveMaster() throws Exception {
        standbyMaster = createServer("standbyMaster", "master");
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                getMetrics(standbyMaster)
                                        .then()
                                        .statusCode(200)
                                        .body(
                                                containsString(
                                                        "node_count{cluster=\"seatunnel\",} 3.0"))
                                        .body(not(containsString(CLUSTER_HEALTH_METRIC_PREFIX))));

        server.stop();

        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                getMetrics(standbyMaster)
                                        .then()
                                        .statusCode(200)
                                        .body(
                                                containsString(
                                                        "seatunnel_engine_cluster_member_count{cluster=\"seatunnel\",} 2.0"))
                                        .body(
                                                containsString(
                                                        "seatunnel_engine_cluster_master_change_total{cluster=\"seatunnel\",} 1.0"))
                                        .body(
                                                containsString(
                                                        "seatunnel_engine_cluster_member_leave_total{cluster=\"seatunnel\",} 1.0")));
        getMetrics(secondServer)
                .then()
                .statusCode(200)
                .body(not(containsString(CLUSTER_HEALTH_METRIC_PREFIX)));
    }

    @Override
    @BeforeEach
    public void startUp() throws Exception {

        // Start the worker and the master concurrently, not sequentially. A lite (worker-only)
        // node can never self-promote to Hazelcast master by itself (LiteNodeDropOutTcpIpJoiner
        // rejects it at two separate gates), so the worker's join attempt only succeeds once the
        // master becomes reachable and it retries into it. createServer() does real, sequential
        // per-container setup (image pull, file/jar copy, in-container exec) before the join
        // protocol even starts; starting the master only after the worker's entire setup has
        // already finished pushes the master's availability further out, and can push it past
        // the worker's own join-retry budget, timing out before ever exercising this PR's actual
        // separated-cluster routing scenario. Starting both concurrently keeps the worker's
        // retry loop genuinely racing the master's startup instead of an artificial one.
        ExecutorService bootstrapExecutor = Executors.newFixedThreadPool(2);
        Future<GenericContainer<?>> secondServerFuture =
                bootstrapExecutor.submit(() -> createServer("secondServer", "worker"));
        Future<GenericContainer<?>> serverFuture =
                bootstrapExecutor.submit(() -> createServer("server", "master"));
        GenericContainer<?> workerServer = null;
        GenericContainer<?> masterServer = null;
        Exception bootstrapFailure = null;
        AtomicBoolean bootstrapInterrupted = new AtomicBoolean();
        try {
            try {
                workerServer = waitForBootstrapContainer(secondServerFuture, bootstrapInterrupted);
            } catch (Exception e) {
                bootstrapFailure = e;
            }

            try {
                masterServer = waitForBootstrapContainer(serverFuture, bootstrapInterrupted);
            } catch (Exception e) {
                if (bootstrapFailure == null) {
                    bootstrapFailure = e;
                } else {
                    bootstrapFailure.addSuppressed(e);
                }
            }

            if (bootstrapFailure == null && bootstrapInterrupted.get()) {
                bootstrapFailure = new InterruptedException();
            }

            if (bootstrapFailure != null) {
                closeBootstrapContainer(workerServer, bootstrapFailure);
                closeBootstrapContainer(masterServer, bootstrapFailure);
                if (bootstrapInterrupted.get()) {
                    Thread.currentThread().interrupt();
                }
                throw unwrapExecutionException(bootstrapFailure);
            }
            secondServer = workerServer;
            server = masterServer;
        } finally {
            bootstrapExecutor.shutdown();
        }

        // check cluster
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () -> {
                            Response response =
                                    given().get(
                                                    http
                                                            + server.getHost()
                                                            + colon
                                                            + server.getFirstMappedPort()
                                                            + "/hazelcast/rest/cluster");
                            response.then().statusCode(200);
                            Assertions.assertEquals(
                                    2, response.jsonPath().getList("members").size());
                        });
        String JobId =
                submitJob(
                                server,
                                server.getMappedPort(5801),
                                RestConstant.CONTEXT_PATH,
                                "STREAMING",
                                jobName,
                                paramJobName)
                        .getBody()
                        .jsonPath()
                        .getString("jobId");

        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () -> {
                            Assertions.assertNotNull(JobId);
                            given().get(
                                            http
                                                    + server.getHost()
                                                    + colon
                                                    + server.getFirstMappedPort()
                                                    + CONTEXT_PATH
                                                    + RestConstant.REST_URL_JOB_INFO
                                                    + "/"
                                                    + JobId)
                                    .then()
                                    .statusCode(200)
                                    .body("jobStatus", equalTo("RUNNING"));
                        });
    }

    private GenericContainer<?> waitForBootstrapContainer(
            Future<GenericContainer<?>> containerFuture, AtomicBoolean interrupted)
            throws Exception {
        while (true) {
            try {
                return containerFuture.get();
            } catch (InterruptedException e) {
                interrupted.set(true);
            }
        }
    }

    private void closeBootstrapContainer(
            GenericContainer<?> container, Exception bootstrapFailure) {
        if (container == null) {
            return;
        }
        try {
            container.close();
        } catch (Exception closeException) {
            bootstrapFailure.addSuppressed(closeException);
        }
    }

    private Exception unwrapExecutionException(Exception exception) {
        if (exception instanceof ExecutionException) {
            Throwable cause = exception.getCause();
            if (cause instanceof Exception) {
                return (Exception) cause;
            }
        }
        return exception;
    }

    public void testGetMetrics(GenericContainer<?> server, String testClusterName, boolean isMaster)
            throws InterruptedException {
        Response response = getMetrics(server);
        ValidatableResponse validatableResponse =
                response.then()
                        .statusCode(200)
                        // Use regular expressions to verify whether the response body is the
                        // indicator data
                        // of Prometheus
                        // Metric data is usually multi-line, use newlines for validation
                        .body(matchesRegex("(?s)^.*# HELP.*# TYPE.*$"))
                        // Verify that the response body contains a specific metric
                        // JVM metrics
                        .body(containsString("jvm_threads"))
                        .body(containsString("jvm_memory_pool"))
                        .body(containsString("jvm_gc"))
                        .body(containsString("jvm_info"))
                        .body(containsString("jvm_memory_bytes"))
                        .body(containsString("jvm_classes"))
                        .body(containsString("jvm_buffer_pool"))
                        .body(containsString("process_start"))
                        // cluster_info
                        .body(containsString("cluster_info{cluster=\"" + testClusterName))
                        // cluster_time
                        .body(containsString("cluster_time{cluster=\"" + testClusterName));

        if (isMaster) {
            validatableResponse
                    // Job thread pool metrics
                    .body(
                            matchesRegex(
                                    "(?s)^.*job_thread_pool_activeCount\\{cluster=\""
                                            + testClusterName
                                            + "\",address=.*$"))
                    .body(
                            matchesRegex(
                                    "(?s)^.*job_thread_pool_completedTask_total\\{cluster=\""
                                            + testClusterName
                                            + "\",address=.*$"))
                    .body(
                            matchesRegex(
                                    "(?s)^.*job_thread_pool_corePoolSize\\{cluster=\""
                                            + testClusterName
                                            + "\",address=.*$"))
                    .body(
                            matchesRegex(
                                    "(?s)^.*job_thread_pool_maximumPoolSize\\{cluster=\""
                                            + testClusterName
                                            + "\",address=.*$"))
                    .body(
                            matchesRegex(
                                    "(?s)^.*job_thread_pool_poolSize\\{cluster=\""
                                            + testClusterName
                                            + "\",address=.*$"))
                    .body(
                            matchesRegex(
                                    "(?s)^.*job_thread_pool_task_total\\{cluster=\""
                                            + testClusterName
                                            + "\",address=.*$"))
                    .body(
                            matchesRegex(
                                    "(?s)^.*job_thread_pool_queueTaskCount\\{cluster=\""
                                            + testClusterName
                                            + "\",address=.*$"))
                    .body(
                            matchesRegex(
                                    "(?s)^.*job_thread_pool_rejection_total\\{cluster=\""
                                            + testClusterName
                                            + "\",address=.*$"))
                    // Job count metrics
                    .body(
                            containsString(
                                    "job_count{cluster=\""
                                            + testClusterName
                                            + "\",type=\"canceled\",} 0.0"))
                    .body(
                            containsString(
                                    "job_count{cluster=\""
                                            + testClusterName
                                            + "\",type=\"cancelling\",} 0.0"))
                    .body(
                            containsString(
                                    "job_count{cluster=\""
                                            + testClusterName
                                            + "\",type=\"created\",} 0.0"))
                    .body(
                            containsString(
                                    "job_count{cluster=\""
                                            + testClusterName
                                            + "\",type=\"failed\",} 0.0"))
                    .body(
                            containsString(
                                    "job_count{cluster=\""
                                            + testClusterName
                                            + "\",type=\"failing\",} 0.0"))
                    .body(
                            containsString(
                                    "job_count{cluster=\""
                                            + testClusterName
                                            + "\",type=\"finished\",} 0.0"))
                    // Running job count is 1
                    .body(
                            containsString(
                                    "job_count{cluster=\""
                                            + testClusterName
                                            + "\",type=\"running\",} 1.0"))
                    .body(
                            containsString(
                                    "job_count{cluster=\""
                                            + testClusterName
                                            + "\",type=\"scheduled\",} 0.0"));
        }
        // Cluster health and topology metrics are exported by the active master only
        if (isMaster) {
            for (String metric : CLUSTER_HEALTH_METRICS) {
                validatableResponse.body(
                        containsString(metric + "{cluster=\"" + testClusterName + "\",}"));
            }
        } else {
            validatableResponse.body(not(containsString(CLUSTER_HEALTH_METRIC_PREFIX)));
        }
        // Node
        validatableResponse
                .body(
                        matchesRegex(
                                "(?s)^.*node_state\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*$"))
                // hazelcast_executor_executedCount
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_executedCount\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"async\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_executedCount\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"client\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_executedCount\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"clientBlocking\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_executedCount\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"clientQuery\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_executedCount\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"io\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_executedCount\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"offloadable\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_executedCount\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"scheduled\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_executedCount\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"system\".*$"))
                // hazelcast_executor_isShutdown

                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_isShutdown\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"async\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_isShutdown\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"client\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_isShutdown\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"clientBlocking\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_isShutdown\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"clientQuery\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_isShutdown\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"io\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_isShutdown\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"offloadable\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_isShutdown\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"scheduled\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_isShutdown\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"system\".*$"))

                // hazelcast_executor_isTerminated
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_isTerminated\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"async\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_isTerminated\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"client\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_isTerminated\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"clientBlocking\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_isTerminated\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"clientQuery\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_isTerminated\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"io\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_isTerminated\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"offloadable\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_isTerminated\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"scheduled\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_isTerminated\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"system\".*$"))

                // hazelcast_executor_maxPoolSize
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_maxPoolSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"async\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_maxPoolSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"client\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_maxPoolSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"clientBlocking\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_maxPoolSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"clientQuery\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_maxPoolSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"io\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_maxPoolSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"offloadable\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_maxPoolSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"scheduled\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_maxPoolSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"system\".*$"))

                // hazelcast_executor_poolSize
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_poolSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"async\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_poolSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"client\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_poolSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"clientBlocking\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_poolSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"clientQuery\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_poolSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"io\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_poolSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"offloadable\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_poolSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"scheduled\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_poolSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"system\".*$"))

                // hazelcast_executor_queueRemainingCapacity
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_queueRemainingCapacity\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"async\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_queueRemainingCapacity\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"client\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_queueRemainingCapacity\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"clientBlocking\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_queueRemainingCapacity\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"clientQuery\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_queueRemainingCapacity\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"io\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_queueRemainingCapacity\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"offloadable\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_queueRemainingCapacity\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"scheduled\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_queueRemainingCapacity\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"system\".*$"))

                // hazelcast_executor_queueSize
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_queueSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"async\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_queueSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"client\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_queueSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"clientBlocking\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_queueSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"clientQuery\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_queueSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"io\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_queueSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"offloadable\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_queueSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"scheduled\".*$"))
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_executor_queueSize\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*,type=\"system\".*$"))

                // hazelcast_partition_partitionCount
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_partition_partitionCount\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*$"))
                // hazelcast_partition_activePartition
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_partition_activePartition\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*$"))
                // hazelcast_partition_isClusterSafe
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_partition_isClusterSafe\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*$"))
                // hazelcast_partition_isLocalMemberSafe
                .body(
                        matchesRegex(
                                "(?s)^.*hazelcast_partition_isLocalMemberSafe\\{cluster=\""
                                        + testClusterName
                                        + "\",address=.*$"));
        if (!isMaster) {
            validatableResponse.body(not(containsString("job_thread_pool_activeCount")));
        }
    }

    @Override
    @AfterEach
    public void tearDown() throws Exception {
        super.tearDown();
        if (secondServer != null) {
            secondServer.close();
        }
        if (standbyMaster != null) {
            standbyMaster.close();
        }
    }

    private Response getMetrics(GenericContainer<?> container) {
        return given().get(
                        http
                                + container.getHost()
                                + colon
                                + container.getFirstMappedPort()
                                + "/hazelcast/rest/instance/metrics");
    }

    private Response submitJob(
            GenericContainer<?> container,
            int port,
            String contextPath,
            String jobMode,
            String jobName,
            String paramJobName) {
        return submitJob(jobMode, container, port, contextPath, false, jobName, paramJobName);
    }

    private Response submitJob(
            String jobMode,
            GenericContainer<?> container,
            int port,
            String contextPath,
            boolean isStartWithSavePoint,
            String jobName,
            String paramJobName) {
        String requestBody =
                "{\n"
                        + "    \"env\": {\n"
                        + "        \"job.name\": \""
                        + jobName
                        + "\",\n"
                        + "        \"job.mode\": \""
                        + jobMode
                        + "\"\n"
                        + "    },\n"
                        + "    \"source\": [\n"
                        + "        {\n"
                        + "            \"plugin_name\": \"FakeSource\",\n"
                        + "            \"plugin_output\": \"fake\",\n"
                        + "            \"row.num\": 100,\n"
                        + "            \"schema\": {\n"
                        + "                \"fields\": {\n"
                        + "                    \"name\": \"string\",\n"
                        + "                    \"age\": \"int\",\n"
                        + "                    \"card\": \"int\"\n"
                        + "                }\n"
                        + "            }\n"
                        + "        }\n"
                        + "    ],\n"
                        + "    \"transform\": [\n"
                        + "    ],\n"
                        + "    \"sink\": [\n"
                        + "        {\n"
                        + "            \"plugin_name\": \"Console\",\n"
                        + "            \"plugin_input\": [\"fake\"]\n"
                        + "        }\n"
                        + "    ]\n"
                        + "}";
        String parameters = null;
        if (paramJobName != null) {
            parameters = "jobName=" + paramJobName;
        }
        if (isStartWithSavePoint) {
            parameters = parameters + "&isStartWithSavePoint=true";
        }
        Response response =
                given().body(requestBody)
                        .header("Content-Type", "application/json; charset=utf-8")
                        .post(
                                parameters == null
                                        ? http
                                                + container.getHost()
                                                + colon
                                                + port
                                                + contextPath
                                                + RestConstant.REST_URL_SUBMIT_JOB
                                        : http
                                                + container.getHost()
                                                + colon
                                                + port
                                                + contextPath
                                                + RestConstant.REST_URL_SUBMIT_JOB
                                                + "?"
                                                + parameters);
        return response;
    }

    private GenericContainer<?> createServer(String networkAlias, String role)
            throws IOException, InterruptedException {

        GenericContainer<?> server =
                new GenericContainer<>(getDockerImage())
                        .withNetwork(NETWORK)
                        .withEnv("TZ", "UTC")
                        .withCommand(
                                ContainerUtil.adaptPathForWin(binPath.toString()) + " -r " + role)
                        .withNetworkAliases(networkAlias)
                        .withExposedPorts()
                        .withLogConsumer(
                                new Slf4jLogConsumer(
                                        DockerLoggerFactory.getLogger(
                                                "seatunnel-engine:" + JDK_DOCKER_IMAGE)))
                        .waitingFor(Wait.forListeningPort());
        copySeaTunnelStarterToContainer(server);
        server.setExposedPorts(Arrays.asList(5801));
        server.withCopyFileToContainer(
                MountableFile.forHostPath(
                        PROJECT_ROOT_PATH
                                + "/seatunnel-e2e/seatunnel-engine-e2e/connector-seatunnel-e2e-base/src/test/resources/"),
                config.toString());
        server.withCopyFileToContainer(
                MountableFile.forHostPath(
                        PROJECT_ROOT_PATH
                                + "/seatunnel-e2e/seatunnel-engine-e2e/connector-seatunnel-e2e-base/src/test/resources/master-worker-cluster/"),
                config.toString());
        server.withCopyFileToContainer(
                MountableFile.forHostPath(MavenJarUtil.getHadoop3UberJarPath()),
                CONTAINER_HADOOP_JAR_PATH.toString());
        server.start();
        // execute extra commands
        executeExtraCommands(server);
        ContainerUtil.copyConnectorJarToContainer(
                server,
                confFile,
                getConnectorModulePath(),
                getConnectorNamePrefix(),
                getConnectorType(),
                SEATUNNEL_HOME);

        return server;
    }
}
