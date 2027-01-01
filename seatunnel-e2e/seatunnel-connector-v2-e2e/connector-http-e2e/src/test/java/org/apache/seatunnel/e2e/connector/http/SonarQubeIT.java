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

package org.apache.seatunnel.e2e.connector.http;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.container.seatunnel.SeaTunnelContainer;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import com.sun.net.httpserver.HttpServer;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks installed connector output against fixed HTTP fixtures, including exact typed values. A
 * malformed row, lost nested field or changed numeric/text mapping must fail the Assert sink.
 */
class SonarQubeIT extends TestSuiteBase implements TestResource {
    private GenericContainer<?> fixture;

    @BeforeAll
    @Override
    public void startUp() {
        fixture =
                new GenericContainer<>(DockerImageName.parse("nginx:1.27.5-alpine"))
                        .withNetwork(NETWORK)
                        .withNetworkAliases("sonarqube-fixture")
                        .withCopyFileToContainer(
                                MountableFile.forClasspathResource("sonarqube_nginx.conf"),
                                "/etc/nginx/conf.d/default.conf")
                        .withExposedPorts(80)
                        .waitingFor(Wait.forHttp("/health").forStatusCode(200));
        fixture.start();
    }

    @AfterAll
    @Override
    public void tearDown() {
        if (fixture != null) {
            fixture.close();
        }
    }

    /*
     * The job retains the two-row bound and checks every fixture value through contract_ok.
     */
    @TestTemplate
    void readsRequestedProjectMeasures(TestContainer container) throws Exception {
        Container.ExecResult result = container.executeJob("/sonarqube_to_assert.conf");
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
    }
    /**
     * Requires checkpoints during a fully validated, throttled report and then demonstrates the
     * inherited null-state whole-read replay. Console output is not a transactional commit receipt.
     */
    @Test
    @Timeout(value = 4, unit = TimeUnit.MINUTES)
    void checkpointsThrottledMeasuresAndRestoresTheWholeRead() throws Exception {
        List<String> measures = new ArrayList<>();
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            String metric = "metric_" + i;
            String value =
                    "{\"metric\":\"" + metric + "\",\"value\":\"" + i + "\",\"bestValue\":false}";
            measures.add(value);
            expected.add(
                    "example:fixture, Checkpoint fixture, "
                            + metric
                            + ", "
                            + i
                            + ", false, "
                            + value);
        }
        byte[] body =
                ("{\"component\":{\"key\":\"example:fixture\",\"name\":\"Checkpoint fixture\","
                                + "\"qualifier\":\"TRK\",\"measures\":["
                                + String.join(",", measures)
                                + "]}}")
                        .getBytes(StandardCharsets.UTF_8);
        List<String> requests = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
        server.createContext(
                "/sonarqube/api/measures/component",
                exchange -> {
                    requests.add(exchange.getRequestURI().toString());
                    exchange.sendResponseHeaders(200, body.length);
                    try (OutputStream output = exchange.getResponseBody()) {
                        output.write(body);
                    }
                });
        SeaTunnelContainer engine = new SeaTunnelContainer();
        ExecutorService command = Executors.newSingleThreadExecutor();
        String job = Long.toString(System.currentTimeMillis());
        String config = "/sonarqube_throttled_to_console.conf";
        String[] arguments = {
            "sonar.origin=http://host.testcontainers.internal:" + server.getAddress().getPort()
        };
        Future<Container.ExecResult> original = null;
        try {
            server.start();
            Testcontainers.exposeHostPorts(server.getAddress().getPort());
            // Even partial startup and submission failures execute all owned cleanup below.
            engine.startUp();
            original = command.submit(() -> engine.executeJob(config, job, arguments));
            Awaitility.await()
                    .atMost(45, TimeUnit.SECONDS)
                    .until(() -> !sonarRows(engine.getServerLogs()).isEmpty());
            long baseline = engine.getCompletedCheckpointCount(job);
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                assertTrue(engine.getCompletedCheckpointCount(job) >= baseline + 2);
                                assertTrue(sonarRows(engine.getServerLogs()).size() < 20);
                                assertEquals(1, requests.size());
                            });
            assertEquals(0, engine.savepointJob(job).getExitCode());
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertEquals("SAVEPOINT_DONE", engine.getJobStatus(job)));
            assertEquals(0, original.get(30, TimeUnit.SECONDS).getExitCode());
            List<String> prefix = sonarRows(engine.getServerLogs());
            assertTrue(!prefix.isEmpty() && prefix.size() < expected.size());
            assertEquals(expected.subList(0, prefix.size()), prefix);
            int offset = engine.getServerLogs().length();
            assertEquals(0, engine.restoreJob(config, job, arguments).getExitCode());
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertEquals("FINISHED", engine.getJobStatus(job)));
            assertEquals(
                    expected,
                    sonarRows(engine.getServerLogs().substring(offset)),
                    "null split state repeats the full current report, including its accepted prefix");
            assertEquals(2, requests.size());
            assertEquals(requests.get(0), requests.get(1));
        } finally {
            try {
                if (original != null && !original.isDone()) {
                    try {
                        engine.cancelJob(job);
                    } finally {
                        original.cancel(true);
                    }
                }
            } finally {
                try {
                    engine.tearDown();
                } finally {
                    server.stop(0);
                    command.shutdownNow();
                    assertTrue(command.awaitTermination(10, TimeUnit.SECONDS));
                }
            }
        }
    }

    private static List<String> sonarRows(String logs) {
        List<String> rows = new ArrayList<>();
        String marker = "SeaTunnelRow#kind=INSERT : ";
        for (String line : logs.split("\\R")) {
            int start = line.indexOf(marker);
            if (start >= 0) {
                rows.add(line.substring(start + marker.length()));
            }
        }
        return rows;
    }
}
