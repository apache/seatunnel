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
import org.apache.seatunnel.connectors.doris.rest.models.RespContent;
import org.apache.seatunnel.connectors.doris.sink.LoadStatus;
import org.apache.seatunnel.connectors.doris.util.HttpUtil;

import org.apache.http.Header;
import org.apache.http.ProtocolVersion;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.entity.InputStreamEntity;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.message.BasicHeader;
import org.apache.http.message.BasicStatusLine;
import org.apache.http.protocol.HttpContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DorisStreamLoadTest {

    @ParameterizedTest
    @CsvSource({
        "false, Success, OK",
        "true, Success, OK",
        "false, Fail, AnalysisException",
        "true, Fail, AnalysisException",
        "true, Publish Timeout, Publish delayed"
    })
    void testCheckerAndStopLoadShareResponse(boolean twoPhase, String status, String message)
            throws Exception {
        String json =
                String.format(
                        "{\"Status\":\"%s\",\"Message\":\"%s\",\"TxnId\":42}", status, message);
        CloseableHttpClient upload = mock(CloseableHttpClient.class);
        CloseableHttpResponse response = mockUploadResponse(upload, json);

        try (MockedConstruction<RecordStream> streams = mockConstruction(RecordStream.class)) {
            DorisStreamLoad load = createLoad(upload, twoPhase);
            ExecutorService checker = Executors.newSingleThreadExecutor();
            try {
                load.startLoad("test_job_1");
                load.writeRecord(new byte[] {1});
                load.getPendingLoadFuture().get(5, TimeUnit.SECONDS);
                RecordStream stream = streams.constructed().get(0);
                AtomicReference<String> error = new AtomicReference<>();
                // Force the checker to observe the completed upload before stopLoad can read it.
                doAnswer(
                                invocation -> {
                                    error.set(
                                            checker.submit(load::getLoadFailedMsg)
                                                    .get(5, TimeUnit.SECONDS));
                                    return null;
                                })
                        .when(stream)
                        .endInput();

                RespContent result = load.stopLoad();
                Assertions.assertEquals(status, result.getStatus());
                Assertions.assertEquals(message, result.getMessage());
                Assertions.assertEquals(42L, result.getTxnId());
                if (LoadStatus.FAIL.equals(status)) {
                    Assertions.assertEquals(message, error.get());
                    verify(stream).setErrorMessageByStreamLoad(message);
                } else {
                    Assertions.assertNull(error.get());
                    verify(stream, never()).setErrorMessageByStreamLoad(any());
                }
                verify(response.getEntity()).getContent();
                verify(response).close();
                Assertions.assertNull(load.getLoadFailedMsg());
            } finally {
                checker.shutdownNow();
                load.close();
            }
        }
    }

    @Test
    void testCheckerAndStopLoadShareParseFailure() throws Exception {
        CloseableHttpClient upload = mock(CloseableHttpClient.class);
        CloseableHttpResponse response = mockUploadResponse(upload, "invalid-json");
        try (MockedConstruction<RecordStream> ignored = mockConstruction(RecordStream.class)) {
            DorisStreamLoad load = createLoad(upload, false);
            try {
                load.startLoad("test_job_1");
                load.writeRecord(new byte[] {1});
                load.getPendingLoadFuture().get(5, TimeUnit.SECONDS);

                String error = load.getLoadFailedMsg();
                DorisConnectorException failure =
                        Assertions.assertThrows(DorisConnectorException.class, load::stopLoad);
                Assertions.assertNotNull(error);
                Assertions.assertTrue(error.contains(failure.getCause().getMessage()));
                verify(response.getEntity()).getContent();
                verify(response).close();
            } finally {
                load.close();
            }
        }
    }

    @Test
    void testUploadFailureReachesBufferWhileStoppingLoad() throws Exception {
        CloseableHttpClient upload = mock(CloseableHttpClient.class);
        when(upload.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenThrow(new IOException("upload rejected"));
        try (MockedConstruction<RecordStream> streams = mockConstruction(RecordStream.class)) {
            DorisStreamLoad load = createLoad(upload, false);
            try {
                load.startLoad("test_job_1");
                load.writeRecord(new byte[] {1});
                Assertions.assertThrows(
                        ExecutionException.class,
                        () -> load.getPendingLoadFuture().get(5, TimeUnit.SECONDS));

                // Run the same check as the scheduler exactly when endInput needs a free buffer.
                RecordStream stream = streams.constructed().get(0);
                doAnswer(
                                invocation -> {
                                    String error = load.getLoadFailedMsg();
                                    Assertions.assertNotNull(error);
                                    throw new IOException(error);
                                })
                        .when(stream)
                        .endInput();

                IOException failure = Assertions.assertThrows(IOException.class, load::stopLoad);
                Assertions.assertTrue(failure.getMessage().contains("upload rejected"));
                verify(stream).setErrorMessageByStreamLoad(failure.getMessage());
                Assertions.assertNull(load.getPendingLoadFuture());
                Assertions.assertNull(load.stopLoad());
            } finally {
                load.close();
            }
        }
    }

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

    private DorisStreamLoad createLoad(CloseableHttpClient upload, boolean twoPhase) {
        try (MockedConstruction<HttpUtil> ignored =
                mockConstruction(
                        HttpUtil.class,
                        (util, context) ->
                                when(util.getStreamLoadHttpClient()).thenReturn(upload))) {
            return new DorisStreamLoad(
                    "fe1:8030",
                    TablePath.of("test_db", "test_table"),
                    createSinkConfig(false, twoPhase),
                    new LabelGenerator("test_job", twoPhase),
                    mock(CloseableHttpClient.class));
        }
    }

    private CloseableHttpResponse mockUploadResponse(CloseableHttpClient upload, String json)
            throws IOException {
        CloseableHttpResponse response = mock(CloseableHttpResponse.class);
        when(response.getStatusLine())
                .thenReturn(new BasicStatusLine(new ProtocolVersion("HTTP", 1, 1), 200, "OK"));
        // Reusing the same input stream exposes a second read of a consumed entity.
        InputStreamEntity entity =
                spy(
                        new InputStreamEntity(
                                new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8))));
        when(response.getEntity()).thenReturn(entity);
        when(upload.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenReturn(response);
        return response;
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
