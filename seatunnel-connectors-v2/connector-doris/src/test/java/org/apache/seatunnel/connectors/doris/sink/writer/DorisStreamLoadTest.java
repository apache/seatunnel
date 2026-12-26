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

package org.apache.seatunnel.connectors.doris.sink.writer;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.connectors.doris.config.DorisSinkConfig;
import org.apache.seatunnel.connectors.doris.exception.DorisConnectorException;
import org.apache.seatunnel.connectors.doris.util.HttpUtil;

import org.apache.http.Header;
import org.apache.http.ProtocolVersion;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.message.BasicHeader;
import org.apache.http.message.BasicStatusLine;
import org.apache.http.protocol.HttpContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DorisStreamLoadTest {

    @Test
    void testAbortPreCommitAddsRedirectDiagnostics() throws Exception {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse response = mock(CloseableHttpResponse.class);
        Header location =
                new BasicHeader("Location", "http://be1:8040/api/test_db/test_table/_stream_load");
        when(response.getStatusLine())
                .thenReturn(
                        new BasicStatusLine(
                                new ProtocolVersion("HTTP", 1, 1), 307, "Temporary Redirect"));
        when(response.getFirstHeader("Location")).thenReturn(location);
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenReturn(response);

        DorisStreamLoad streamLoad =
                new DorisStreamLoad(
                        "fe1:8030",
                        TablePath.of("test_db", "test_table"),
                        createSinkConfig(true, true),
                        new LabelGenerator("test_job", true),
                        httpClient);

        DorisConnectorException exception =
                Assertions.assertThrows(
                        DorisConnectorException.class,
                        () -> streamLoad.abortPreCommit("test_job", 1L));

        Assertions.assertTrue(exception.getMessage().contains("307 Temporary Redirect"));
        Assertions.assertTrue(
                exception
                        .getMessage()
                        .contains("Location=http://be1:8040/api/test_db/test_table/_stream_load"));
        Assertions.assertTrue(exception.getMessage().contains("direct_to_be=true"));
        Assertions.assertTrue(exception.getMessage().contains("2pc=true"));
        Assertions.assertTrue(exception.getMessage().contains("stage=pre-commit"));
    }

    @Test
    void testAbortPreCommitAddsRedirectDiagnosticsAfterFollowUpConnectionFailure()
            throws Exception {
        int unreachablePort = reserveUnusedPort();
        String location =
                String.format(
                        "http://127.0.0.1:%s/api/test_db/test_table/_stream_load", unreachablePort);
        HttpServer redirectServer = createRedirectServer(location);
        try (CloseableHttpClient httpClient = new HttpUtil().getHttpClient()) {
            DorisStreamLoad streamLoad =
                    new DorisStreamLoad(
                            "127.0.0.1:" + redirectServer.getAddress().getPort(),
                            TablePath.of("test_db", "test_table"),
                            createSinkConfig(true, true),
                            new LabelGenerator("test_job", true),
                            httpClient);

            DorisConnectorException exception =
                    Assertions.assertThrows(
                            DorisConnectorException.class,
                            () -> streamLoad.abortPreCommit("test_job", 1L));

            Assertions.assertTrue(exception.getMessage().contains("redirect follow-up failed"));
            Assertions.assertTrue(exception.getMessage().contains("Location=" + location));
            Assertions.assertTrue(exception.getMessage().contains("stage=pre-commit"));
        } finally {
            redirectServer.stop(0);
        }
    }

    @Test
    void testAbortPreCommitUsesTheProvidedLabelPrefix() throws Exception {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse preCommitResponse = mock(CloseableHttpResponse.class);
        CloseableHttpResponse abortResponse = mock(CloseableHttpResponse.class);
        when(preCommitResponse.getStatusLine())
                .thenReturn(new BasicStatusLine(new ProtocolVersion("HTTP", 1, 1), 200, "Success"));
        when(preCommitResponse.getEntity())
                .thenReturn(
                        new StringEntity(
                                "{\"TxnId\":123,\"Status\":\"Success\",\"TwoPhaseCommit\":\"true\"}"));
        when(abortResponse.getStatusLine())
                .thenReturn(new BasicStatusLine(new ProtocolVersion("HTTP", 1, 1), 200, "Success"));
        when(abortResponse.getEntity()).thenReturn(new StringEntity("{\"status\":\"Success\"}"));
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenReturn(preCommitResponse, abortResponse);

        DorisStreamLoad streamLoad =
                new DorisStreamLoad(
                        "fe1:8030",
                        TablePath.of("test_db", "test_table"),
                        createSinkConfig(false, true),
                        new LabelGenerator("active_prefix", true),
                        httpClient);

        streamLoad.abortPreCommit("restored_prefix", 1L);

        ArgumentCaptor<HttpUriRequest> requestCaptor =
                ArgumentCaptor.forClass(HttpUriRequest.class);
        verify(httpClient, times(2)).execute(requestCaptor.capture(), any(HttpContext.class));
        Header labelHeader = requestCaptor.getAllValues().get(0).getFirstHeader("label");
        Assertions.assertNotNull(labelHeader);
        Assertions.assertEquals("restored_prefix_1", labelHeader.getValue());
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 0, 16 * 1024 * 1024, 16 * 1024 * 1024 + 1})
    void testCsvPipelinePreservesBatchOrderAndLabelsAcrossTheBufferLimit(int batchBytes)
            throws Exception {
        CountDownLatch firstArrived = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        List<String> payloads = Collections.synchronizedList(new ArrayList<>());
        List<String> labels = Collections.synchronizedList(new ArrayList<>());
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/api/test_db/test_table/_stream_load",
                exchange -> {
                    String label = exchange.getRequestHeaders().getFirst("label");
                    labels.add(label);
                    try (InputStream input = exchange.getRequestBody()) {
                        payloads.add(new String(input.readAllBytes(), StandardCharsets.UTF_8));
                    }
                    if ("batch_1".equals(label)) {
                        firstArrived.countDown();
                        try {
                            if (!releaseFirst.await(10, TimeUnit.SECONDS)) {
                                exchange.sendResponseHeaders(500, -1);
                                exchange.close();
                                return;
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            exchange.close();
                            return;
                        }
                    }
                    byte[] response = "{\"Status\":\"Success\"}".getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, response.length);
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write(response);
                    }
                });
        server.start();
        DorisSinkConfig config = createSinkConfig(false, false);
        config.setCsvAsyncBatch(true);
        config.getStreamLoadProps().setProperty("format", "csv");
        DorisStreamLoad streamLoad =
                new DorisStreamLoad(
                        "127.0.0.1:" + server.getAddress().getPort(),
                        TablePath.of("test_db", "test_table"),
                        config,
                        new LabelGenerator("pipeline", false),
                        new HttpUtil().getHttpClient());
        try {
            streamLoad.startLoad("batch_1");
            streamLoad.writeRecord("first".getBytes(StandardCharsets.UTF_8));
            streamLoad.writeRecord("next line".getBytes(StandardCharsets.UTF_8));
            Assertions.assertTrue(streamLoad.enqueueFixedBatch());
            Assertions.assertTrue(firstArrived.await(10, TimeUnit.SECONDS));
            streamLoad.startLoad("batch_2");
            streamLoad.writeRecord("second batch".getBytes(StandardCharsets.UTF_8));
            Assertions.assertEquals(1, streamLoad.getRecordCount());
            Assertions.assertEquals(Collections.singletonList("batch_1"), labels);
            releaseFirst.countDown();
            String expectedSecondPayload = "second batch";
            if (batchBytes > 0) {
                String boundaryRecord = "x".repeat(batchBytes - expectedSecondPayload.length() - 1);
                streamLoad.writeRecord(boundaryRecord.getBytes(StandardCharsets.UTF_8));
                expectedSecondPayload += "\n" + boundaryRecord;
            }
            if (batchBytes >= 0) {
                boolean fixed = streamLoad.enqueueFixedBatch();
                Assertions.assertEquals(batchBytes <= 16 * 1024 * 1024, fixed);
                if (fixed) {
                    streamLoad.startLoad("unused");
                }
            }
            streamLoad.stopLoad();
            // A non-2PC writer flushes once at prepareCommit and again at close.
            Assertions.assertNull(streamLoad.stopLoad());
            Assertions.assertEquals(Arrays.asList("batch_1", "batch_2"), labels);
            Assertions.assertEquals(2, payloads.size());
            Assertions.assertEquals("first\nnext line", payloads.get(0));
            Assertions.assertTrue(
                    expectedSecondPayload.equals(payloads.get(1)), "second batch payload");
        } finally {
            releaseFirst.countDown();
            try {
                streamLoad.close();
            } finally {
                server.stop(0);
            }
        }
    }

    private DorisSinkConfig createSinkConfig(boolean directToBe, boolean enable2PC) {
        Map<String, Object> options = new HashMap<>();
        options.put("fenodes", "fe1:8030");
        options.put("benodes", "be1:8040");
        options.put("direct_to_be", directToBe);
        options.put("sink.enable-2pc", enable2PC);
        options.put("username", "root");
        options.put("password", "");
        options.put("database", "test_db");
        options.put("table", "test_table");
        options.put("sink.label-prefix", "test_job");
        options.put("doris.config", createStreamLoadProperties());
        return DorisSinkConfig.of(ReadonlyConfig.fromMap(options));
    }

    private Map<String, String> createStreamLoadProperties() {
        Map<String, String> properties = new HashMap<>();
        properties.put("format", "json");
        properties.put("read_json_by_line", "true");
        return properties;
    }

    private HttpServer createRedirectServer(String location) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/api/test_db/test_table/_stream_load",
                exchange -> writeRedirectResponse(exchange, location));
        server.setExecutor(Executors.newCachedThreadPool());
        server.start();
        return server;
    }

    private void writeRedirectResponse(HttpExchange exchange, String location) throws IOException {
        exchange.getResponseHeaders().add("Location", location);
        exchange.sendResponseHeaders(307, -1);
        try (OutputStream outputStream = exchange.getResponseBody()) {
            outputStream.flush();
        }
    }

    private int reserveUnusedPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
