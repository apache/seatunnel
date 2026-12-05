/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.e2e.connector.harvest;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.container.TestContainerId;
import org.apache.seatunnel.e2e.common.container.flink.AbstractTestFlinkContainer;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.Container;

import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;

/**
 * Exercises the registered source through the actual job engine with deterministic API responses.
 */
public class HarvestIT extends TestSuiteBase implements TestResource {
    private HttpServer server;
    private int port;
    private volatile CountDownLatch blockedRequest;
    private volatile CountDownLatch releaseRequest;
    private final AtomicInteger requests = new AtomicInteger();

    @BeforeAll
    @Override
    public void startUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress(0), 0);
        port = server.getAddress().getPort();
        Testcontainers.exposeHostPorts(port);
        server.createContext(
                "/v2/time_entries",
                exchange -> {
                    CountDownLatch blocked = blockedRequest;
                    if (blocked != null) {
                        blocked.countDown();
                        try {
                            if (!releaseRequest.await(2, TimeUnit.MINUTES)) {
                                throw new IOException(
                                        "Cancellation test did not release its request");
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException("Cancellation test server interrupted", e);
                        } finally {
                            exchange.close();
                        }
                        return;
                    }
                    int status = 200;
                    String body;
                    String query = exchange.getRequestURI().getQuery();
                    int count = requests.incrementAndGet();
                    if (!"Bearer harvest-test-token"
                                    .equals(exchange.getRequestHeaders().getFirst("Authorization"))
                            || !"12345"
                                    .equals(
                                            exchange.getRequestHeaders()
                                                    .getFirst("Harvest-Account-Id"))
                            || !"Apache SeaTunnel (https://seatunnel.apache.org/)"
                                    .equals(exchange.getRequestHeaders().getFirst("User-Agent"))
                            || !"GET".equals(exchange.getRequestMethod())
                            || query == null
                            || !query.contains("per_page=2")
                            || !query.contains("from=2026-11-01")) {
                        status = 400;
                        body = "{\"error\":\"unexpected request\"}";
                    } else if (count == 1) {
                        status = 429;
                        exchange.getResponseHeaders().set("Retry-After", "0");
                        body = "{}";
                    } else if (query.contains("page=1&")) {
                        body =
                                "{\"page\":1,\"next_page\":2,\"time_entries\":["
                                        + entry(1)
                                        + ","
                                        + entry(2)
                                        + "]}";
                    } else if (query.contains("page=2&")) {
                        body =
                                "{\"page\":2,\"next_page\":null,\"time_entries\":["
                                        + entry(3)
                                        + "]}";
                    } else {
                        status = 400;
                        body = "{\"error\":\"unexpected page\"}";
                    }
                    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(status, bytes.length);
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write(bytes);
                    }
                });
        server.start();
    }

    private static String entry(int id) {
        return "{\"id\":" + id + ",\"hours\":1.25,\"notes\":null,\"spent_date\":\"2026-11-23\"}";
    }

    @BeforeEach
    public void resetRequests() {
        requests.set(0);
    }

    @AfterAll
    @Override
    public void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    @TestTemplate
    public void readsTimeEntries(TestContainer container) throws IOException, InterruptedException {
        Container.ExecResult result =
                container.executeJob(
                        "/harvest_source_to_assert.conf",
                        Collections.singletonList("harvest.test.port=" + port));
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        Assertions.assertEquals(3, requests.get());
    }
    /** Cancels through the real engine entry while the vendor endpoint has not replied. */
    @TestTemplate
    public void cancelsAnOutstandingRequest(TestContainer container) throws Exception {
        Assumptions.assumeTrue(
                container.identifier() == TestContainerId.SEATUNNEL
                        || container instanceof AbstractTestFlinkContainer,
                "The Spark test container does not expose job cancellation");
        blockedRequest = new CountDownLatch(1);
        releaseRequest = new CountDownLatch(1);
        try {
            if (container instanceof AbstractTestFlinkContainer) {
                cancelFlinkRequest((AbstractTestFlinkContainer) container);
            } else {
                cancelZetaRequest(container);
            }
        } finally {
            releaseRequest.countDown();
            blockedRequest = null;
        }
    }

    private void cancelFlinkRequest(AbstractTestFlinkContainer container) throws Exception {
        String jobId =
                container.submitDetachedJob(
                        "/harvest_cancel.conf",
                        Collections.singletonList("harvest.test.port=" + port));
        try {
            Assertions.assertTrue(
                    blockedRequest.await(60, TimeUnit.SECONDS), "Reader did not request a page");
            container.cancelFlinkJob(jobId);
            // Keep the endpoint blocked: a cancellation acknowledgement is not task termination.
            await().atMost(20, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            "CANCELED", container.getFlinkJobStatus(jobId)));
        } catch (Exception | AssertionError failure) {
            try {
                container.cancelFlinkJob(jobId);
            } catch (Exception cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    private void cancelZetaRequest(TestContainer container) throws Exception {
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        CompletableFuture<Container.ExecResult> job =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/harvest_cancel.conf", jobId, "harvest.test.port=" + port);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new java.util.concurrent.CompletionException(e);
                            } catch (IOException e) {
                                throw new java.util.concurrent.CompletionException(e);
                            }
                        });
        try {
            Assertions.assertTrue(
                    blockedRequest.await(60, TimeUnit.SECONDS), "Reader did not request a page");
            Assertions.assertFalse(job.isDone());
            Container.ExecResult cancel = container.cancelJob(jobId);
            Assertions.assertEquals(0, cancel.getExitCode(), cancel.getStderr());
            // The endpoint remains blocked until finally: cancellation must abort the reader I/O.
            await().atMost(20, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            "CANCELED", container.getJobStatus(jobId)));
            job.get(20, TimeUnit.SECONDS);
        } catch (Exception | AssertionError failure) {
            try {
                if (!job.isDone()) {
                    container.cancelJob(jobId);
                }
            } catch (Exception cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }
}
