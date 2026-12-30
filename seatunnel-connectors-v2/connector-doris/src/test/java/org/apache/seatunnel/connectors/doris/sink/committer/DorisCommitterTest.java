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

package org.apache.seatunnel.connectors.doris.sink.committer;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.connectors.doris.config.DorisSinkConfig;
import org.apache.seatunnel.connectors.doris.exception.DorisConnectorException;
import org.apache.seatunnel.connectors.doris.sink.DorisSink;
import org.apache.seatunnel.connectors.doris.util.HttpUtil;

import org.apache.http.Header;
import org.apache.http.ProtocolVersion;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPut;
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

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DorisCommitterTest {

    @Test
    void testCommitAddsRedirectDiagnostics() throws IOException {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse response = mock(CloseableHttpResponse.class);
        Header location =
                new BasicHeader("Location", "http://be1:8040/api/test_db/_stream_load_2pc");
        when(response.getStatusLine())
                .thenReturn(
                        new BasicStatusLine(
                                new ProtocolVersion("HTTP", 1, 1), 307, "Temporary Redirect"));
        when(response.getFirstHeader("Location")).thenReturn(location);
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenReturn(response);

        DorisCommitter committer = new DorisCommitter(createSinkConfig(true, true), httpClient);

        DorisConnectorException exception =
                Assertions.assertThrows(
                        DorisConnectorException.class,
                        () ->
                                committer.commit(
                                        oneCheckpoint(
                                                new DorisCommitInfo("fe1:8030", "test_db", 11L))));

        Assertions.assertTrue(exception.getMessage().contains("307 Temporary Redirect"));
        Assertions.assertTrue(
                exception
                        .getMessage()
                        .contains("Location=http://be1:8040/api/test_db/_stream_load_2pc"));
        Assertions.assertTrue(exception.getMessage().contains("direct_to_be=true"));
        Assertions.assertTrue(exception.getMessage().contains("2pc=true"));
        Assertions.assertTrue(exception.getMessage().contains("stage=commit"));
    }

    @Test
    void testCommitAddsRedirectDiagnosticsAfterFollowUpConnectionFailure() throws Exception {
        int unreachablePort = reserveUnusedPort();
        String location =
                String.format("http://127.0.0.1:%s/api/test_db/_stream_load_2pc", unreachablePort);
        HttpServer redirectServer = createRedirectServer(location);
        DorisCommitInfo commitInfo =
                new DorisCommitInfo(
                        "127.0.0.1:" + redirectServer.getAddress().getPort(), "test_db", 11L);
        try (CloseableHttpClient httpClient = new HttpUtil().getHttpClient()) {
            DorisCommitter committer =
                    new DorisCommitter(createRuntimeConfig(commitInfo.getHostPort()), httpClient);

            DorisConnectorException exception =
                    Assertions.assertThrows(
                            DorisConnectorException.class,
                            () -> committer.commit(oneCheckpoint(commitInfo)));

            Assertions.assertTrue(exception.getMessage().contains("redirect follow-up failed"));
            Assertions.assertTrue(exception.getMessage().contains("Location=" + location));
            Assertions.assertTrue(exception.getMessage().contains("stage=commit"));
        } finally {
            redirectServer.stop(0);
        }
    }

    @Test
    void testAbortStopsAfterFirstSuccessfulResponse() throws IOException {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse response = successResponse();
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenReturn(response);

        DorisCommitter committer = new DorisCommitter(createSinkConfig(true, true), httpClient);
        committer.abort(oneCheckpoint(new DorisCommitInfo("fe1:8030", "test_db", 11L)));

        verify(httpClient, times(1)).execute(any(HttpUriRequest.class), any(HttpContext.class));
    }

    @Test
    void testCommitRetriesNextFrontendInsteadOfUsingRawFenodesString() throws IOException {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse successResponse = successResponse();
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenThrow(new IOException("first fe failed"))
                .thenReturn(successResponse);

        DorisCommitter committer =
                new DorisCommitter(createMultiFrontendConfig(true, true), httpClient);
        committer.commit(oneCheckpoint(new DorisCommitInfo("fe1:8030", "test_db", 12L)));

        ArgumentCaptor<HttpPut> requestCaptor = ArgumentCaptor.forClass(HttpPut.class);
        verify(httpClient, times(2)).execute(requestCaptor.capture(), any(HttpContext.class));

        Assertions.assertEquals(
                "http://fe1:8030/api/test_db/_stream_load_2pc",
                requestCaptor.getAllValues().get(0).getURI().toString());
        Assertions.assertEquals(
                "http://fe2:8030/api/test_db/_stream_load_2pc",
                requestCaptor.getAllValues().get(1).getURI().toString());
    }

    @Test
    void testCommitWaitsUntilLoadIsVisible() throws IOException {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse commitResponse = successResponse();
        CloseableHttpResponse committedResponse = loadStateResponse("COMMITTED");
        CloseableHttpResponse visibleResponse = loadStateResponse("VISIBLE");
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenReturn(commitResponse)
                .thenReturn(committedResponse)
                .thenReturn(visibleResponse);
        List<Integer> sleepRetries = new ArrayList<>();
        DorisCommitter committer =
                new DorisCommitter(createSinkConfig(true, true), httpClient, sleepRetries::add);

        committer.commit(
                oneCheckpoint(new DorisCommitInfo("fe1:8030", "test_db", 12L, "job_label")));

        ArgumentCaptor<HttpUriRequest> requestCaptor =
                ArgumentCaptor.forClass(HttpUriRequest.class);
        verify(httpClient, times(3)).execute(requestCaptor.capture(), any(HttpContext.class));
        Assertions.assertTrue(requestCaptor.getAllValues().get(0) instanceof HttpPut);
        Assertions.assertTrue(requestCaptor.getAllValues().get(1) instanceof HttpGet);
        Assertions.assertEquals(
                "http://fe1:8030/api/test_db/get_load_state?label=job_label",
                requestCaptor.getAllValues().get(1).getURI().toString());
        Assertions.assertEquals(Collections.singletonList(1), sleepRetries);
    }

    @Test
    void testCommitFailsWhenLoadStateIsAborted() throws IOException {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse commitResponse = successResponse();
        CloseableHttpResponse abortedResponse = loadStateResponse("ABORTED");
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenReturn(commitResponse)
                .thenReturn(abortedResponse);
        DorisCommitter committer =
                new DorisCommitter(createSinkConfig(true, true), httpClient, attempts -> {});

        DorisConnectorException exception =
                Assertions.assertThrows(
                        DorisConnectorException.class,
                        () ->
                                committer.commit(
                                        oneCheckpoint(
                                                new DorisCommitInfo(
                                                        "fe1:8030", "test_db", 13L, "job_label"))));

        Assertions.assertTrue(exception.getMessage().contains("ABORTED"));
        Assertions.assertTrue(exception.getMessage().contains("job_label"));
    }

    @Test
    void testCommitFailsWhenLoadStateIsCancelled() throws IOException {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse commitResponse = successResponse();
        CloseableHttpResponse cancelledResponse = loadStateResponse("CANCELLED");
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenReturn(commitResponse)
                .thenReturn(cancelledResponse);
        DorisCommitter committer =
                new DorisCommitter(createSinkConfig(true, true), httpClient, attempts -> {});

        DorisConnectorException exception =
                Assertions.assertThrows(
                        DorisConnectorException.class,
                        () ->
                                committer.commit(
                                        oneCheckpoint(
                                                new DorisCommitInfo(
                                                        "fe1:8030", "test_db", 14L, "job_label"))));

        Assertions.assertTrue(exception.getMessage().contains("CANCELLED"));
    }

    @Test
    void testCommitTimesOutWhenLoadStateStaysUnresolved() throws IOException {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse commitResponse = successResponse();
        CloseableHttpResponse pendingResponse = loadStateResponse("PRE_COMMIT");
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenReturn(commitResponse)
                .thenReturn(pendingResponse);
        List<Integer> sleepRetries = new ArrayList<>();
        DorisCommitter committer =
                new DorisCommitter(
                        createSinkConfigWithVisibilityTimeout(true, true, 1L),
                        httpClient,
                        sleepRetries::add);

        DorisConnectorException exception =
                Assertions.assertThrows(
                        DorisConnectorException.class,
                        () ->
                                committer.commit(
                                        oneCheckpoint(
                                                new DorisCommitInfo(
                                                        "fe1:8030", "test_db", 15L, "job_label"))));

        Assertions.assertTrue(exception.getMessage().contains("Timed out"));
        Assertions.assertTrue(exception.getMessage().contains("1ms"));
        Assertions.assertTrue(exception.getMessage().contains("job_label"));
    }

    @Test
    void testCommitRetriesLoadStatePollOnIOExceptionBeforeDeadline() throws IOException {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse commitResponse = successResponse();
        CloseableHttpResponse visibleResponse = loadStateResponse("VISIBLE");
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenReturn(commitResponse)
                .thenThrow(new IOException("transient fe failure"))
                .thenReturn(visibleResponse);
        List<Integer> sleepRetries = new ArrayList<>();
        DorisCommitter committer =
                new DorisCommitter(
                        createSinkConfigWithVisibilityTimeout(true, true, 60000L),
                        httpClient,
                        sleepRetries::add);

        committer.commit(
                oneCheckpoint(new DorisCommitInfo("fe1:8030", "test_db", 16L, "job_label")));

        ArgumentCaptor<HttpUriRequest> requestCaptor =
                ArgumentCaptor.forClass(HttpUriRequest.class);
        verify(httpClient, times(3)).execute(requestCaptor.capture(), any(HttpContext.class));
        Assertions.assertEquals(Arrays.asList(1), sleepRetries);
    }

    @Test
    void testAbortRetriesNextFrontendOnIOException() throws IOException {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse successResponse = successResponse();
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenThrow(new IOException("first fe failed"))
                .thenReturn(successResponse);

        DorisCommitter committer =
                new DorisCommitter(createMultiFrontendConfig(true, true), httpClient);
        committer.abort(oneCheckpoint(new DorisCommitInfo("fe1:8030", "test_db", 12L)));

        ArgumentCaptor<HttpPut> requestCaptor = ArgumentCaptor.forClass(HttpPut.class);
        verify(httpClient, times(2)).execute(requestCaptor.capture(), any(HttpContext.class));

        Assertions.assertEquals(
                "http://fe1:8030/api/test_db/_stream_load_2pc",
                requestCaptor.getAllValues().get(0).getURI().toString());
        Assertions.assertEquals(
                "http://fe2:8030/api/test_db/_stream_load_2pc",
                requestCaptor.getAllValues().get(1).getURI().toString());
    }

    @Test
    void testCommitBackoffSkipsFinalSleep() throws IOException {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenThrow(new IOException("attempt-1"))
                .thenThrow(new IOException("attempt-2"))
                .thenThrow(new IOException("attempt-3"));

        List<Integer> sleepRetries = new ArrayList<>();
        DorisCommitter committer =
                new DorisCommitter(createSinkConfig(true, true, 2), httpClient, sleepRetries::add);

        Assertions.assertThrows(
                IOException.class,
                () ->
                        committer.commit(
                                oneCheckpoint(new DorisCommitInfo("fe1:8030", "test_db", 21L))));
        Assertions.assertEquals(Arrays.asList(1, 2), sleepRetries);
    }

    @Test
    void testAbortBackoffSkipsFinalSleep() throws IOException {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenThrow(new IOException("attempt-1"))
                .thenThrow(new IOException("attempt-2"))
                .thenThrow(new IOException("attempt-3"));

        List<Integer> sleepRetries = new ArrayList<>();
        DorisCommitter committer =
                new DorisCommitter(createSinkConfig(true, true, 2), httpClient, sleepRetries::add);

        Assertions.assertThrows(
                IOException.class,
                () ->
                        committer.abort(
                                oneCheckpoint(new DorisCommitInfo("fe1:8030", "test_db", 22L))));
        Assertions.assertEquals(Arrays.asList(1, 2), sleepRetries);
    }

    @Test
    void testCommitClosesFailedResponseBeforeRetry() throws IOException {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse failedResponse =
                responseWithStatus(500, "Internal Server Error", null);
        CloseableHttpResponse successResponse = successResponse();
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenReturn(failedResponse)
                .thenReturn(successResponse);

        DorisCommitter committer = new DorisCommitter(createSinkConfig(true, true), httpClient);
        committer.commit(oneCheckpoint(new DorisCommitInfo("fe1:8030", "test_db", 23L)));

        verify(failedResponse, times(1)).close();
        verify(successResponse, times(1)).close();
    }

    @Test
    void testAbortClosesFailedResponseBeforeRetry() throws IOException {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse failedResponse =
                responseWithStatus(500, "Internal Server Error", null);
        CloseableHttpResponse successResponse = successResponse();
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenReturn(failedResponse)
                .thenReturn(successResponse);

        DorisCommitter committer = new DorisCommitter(createSinkConfig(true, true), httpClient);
        committer.abort(oneCheckpoint(new DorisCommitInfo("fe1:8030", "test_db", 24L)));

        verify(failedResponse, times(1)).close();
        verify(successResponse, times(1)).close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCommitAcceptsATransactionCommittedBeforeTheRestore(boolean restore)
            throws IOException {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse alreadyVisible =
                responseWithStatus(
                        200,
                        "OK",
                        new StringEntity(
                                // As Doris 2.1.0 answers a commit of a visible transaction.
                                "{\"status\":\"ANALYSIS_ERROR\",\"msg\":\"TStatus: errCode = 2,"
                                        + " detailMessage = transaction [14] is already visible,"
                                        + " not pre-committed.\"}"));
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenReturn(alreadyVisible)
                .thenReturn(loadStateResponse("VISIBLE"));
        DorisCommitter committer =
                new DorisCommitter(createSinkConfig(true, true), httpClient, attempts -> {});

        commit(
                committer,
                restore,
                oneCheckpoint(new DorisCommitInfo("fe1:8030", "test_db", 14L, "job_label")));

        verify(httpClient, times(2)).execute(any(HttpUriRequest.class), any(HttpContext.class));
    }

    /**
     * Doris no longer knows an old transaction, so it cannot tell whether it was committed or
     * aborted. The restore fails instead of moving past rows that may not be visible, through
     * {@code commit}, which Flink 1.13 to 1.18 calls for restored and new transactions, as through
     * {@code restoreCommit}, which Zeta calls on a restore.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCommitFailsForATransactionDorisNoLongerKnows(boolean restore) throws IOException {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse notFound =
                responseWithStatus(
                        200,
                        "OK",
                        new StringEntity(
                                // As Doris 2.1.0 answers a commit of an unknown transaction.
                                "{\"status\":\"ANALYSIS_ERROR\",\"msg\":\"TStatus: errCode = 2,"
                                        + " detailMessage = transaction [15] not found\"}"));
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenReturn(notFound);
        DorisCommitter committer =
                new DorisCommitter(createSinkConfig(true, true), httpClient, attempts -> {});

        DorisConnectorException exception =
                Assertions.assertThrows(
                        DorisConnectorException.class,
                        () ->
                                commit(
                                        committer,
                                        restore,
                                        oneCheckpoint(
                                                new DorisCommitInfo(
                                                        "fe1:8030", "test_db", 15L, "job_label"))));
        Assertions.assertTrue(
                exception.getMessage().contains("transaction 15 (label job_label)"),
                exception.getMessage());
        Assertions.assertTrue(
                exception.getMessage().contains("no longer known"), exception.getMessage());
        verify(httpClient, times(1)).execute(any(HttpUriRequest.class), any(HttpContext.class));
    }

    /** An aborted transaction lost the checkpoint's rows, so the restore fails. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCommitFailsForAnAbortedTransaction(boolean restore) throws IOException {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse aborted =
                responseWithStatus(
                        200,
                        "OK",
                        new StringEntity(
                                // As Doris 2.1.0 answers a commit of an aborted transaction.
                                "{\"status\":\"ANALYSIS_ERROR\",\"msg\":\"TStatus: errCode = 2,"
                                        + " detailMessage = transaction [16] is already aborted."
                                        + " abort reason: User Abort\"}"));
        when(httpClient.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenReturn(aborted);
        DorisCommitter committer =
                new DorisCommitter(createSinkConfig(true, true), httpClient, attempts -> {});

        DorisConnectorException exception =
                Assertions.assertThrows(
                        DorisConnectorException.class,
                        () ->
                                commit(
                                        committer,
                                        restore,
                                        oneCheckpoint(
                                                new DorisCommitInfo(
                                                        "fe1:8030", "test_db", 16L, "job_label"))));
        Assertions.assertTrue(
                exception.getMessage().contains("transaction [16] is already aborted"));
    }

    /**
     * The sink commits through the aggregated committer, whose commit info Zeta stores with each
     * checkpoint, and no longer through a plain committer.
     */
    @Test
    public void testSinkCommitsThroughTheAggregatedCommitter() throws IOException {
        DorisSink sink = dorisSink(true);
        Assertions.assertFalse(sink.createCommitter().isPresent());
        Assertions.assertTrue(sink.createAggregatedCommitter().get() instanceof DorisCommitter);
        Assertions.assertTrue(sink.getCommitInfoSerializer().isPresent());
        Assertions.assertTrue(sink.getAggregatedCommitInfoSerializer().isPresent());
    }

    /** Every writer's transaction of a checkpoint ends up in the stored commit info. */
    @Test
    public void testCombineKeepsTheTransactionOfEveryWriter() {
        DorisCommitter committer =
                new DorisCommitter(createSinkConfig(true, true), mock(CloseableHttpClient.class));
        DorisCommitInfo first = new DorisCommitInfo("fe1:8030", "test_db", 31L);
        DorisCommitInfo second = new DorisCommitInfo("fe1:8030", "test_db", 32L);

        DorisAggregatedCommitInfo combined = committer.combine(Arrays.asList(first, second));

        Assertions.assertEquals(Arrays.asList(first, second), combined.getCommitInfos());
    }

    /**
     * {@code SinkAggregatedCommitterTask} aborts with null for a checkpoint without commit info,
     * which must not reach Doris.
     */
    @Test
    public void testAbortWithoutCommitInfoDoesNothing() throws Exception {
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        DorisCommitter committer = new DorisCommitter(createSinkConfig(true, true), httpClient);

        committer.abort(null);

        verify(httpClient, never()).execute(any(HttpUriRequest.class), any(HttpContext.class));
    }

    /** Zeta deploys the committer inside a serialized task, before it opens any connection. */
    @Test
    public void testCommitterCanBeSerialized() throws Exception {
        DorisCommitter committer = new DorisCommitter(createSinkConfig(true, true));
        try (ObjectOutputStream output = new ObjectOutputStream(new ByteArrayOutputStream())) {
            output.writeObject(committer);
        }
        committer.close();
    }

    /**
     * Zeta stores the sink in the job plan. The 3.1.0 release jars serialized this DorisSink with
     * 2PC enabled. A plan stored by 3.1.0 must still load, and then commits through the aggregated
     * committer.
     */
    @Test
    public void testSinkStoredBy310StillLoads() throws Exception {
        DorisSink sink = (DorisSink) readFixture("/serialization/doris-sink-3.1.0.base64");
        Assertions.assertFalse(sink.createCommitter().isPresent());
        Assertions.assertTrue(sink.createAggregatedCommitter().get() instanceof DorisCommitter);
    }

    private static void commit(
            DorisCommitter committer, boolean restore, List<DorisAggregatedCommitInfo> checkpoint)
            throws IOException {
        if (restore) {
            committer.restoreCommit(checkpoint);
        } else {
            committer.commit(checkpoint);
        }
    }

    private static List<DorisAggregatedCommitInfo> oneCheckpoint(DorisCommitInfo commitInfo) {
        return Collections.singletonList(
                new DorisAggregatedCommitInfo(Collections.singletonList(commitInfo)));
    }

    private static Object readFixture(String resource) throws Exception {
        try (InputStream input = DorisCommitterTest.class.getResourceAsStream(resource)) {
            Assertions.assertNotNull(input);
            BufferedReader reader =
                    new BufferedReader(new InputStreamReader(input, StandardCharsets.US_ASCII));
            String line;
            while ((line = reader.readLine()) != null && !"-----BEGIN BASE64-----".equals(line)) {
                // Skip the license header.
            }
            Assertions.assertNotNull(line);
            StringBuilder encoded = new StringBuilder();
            while ((line = reader.readLine()) != null) {
                encoded.append(line);
            }
            try (ObjectInputStream objects =
                    new ObjectInputStream(
                            new ByteArrayInputStream(
                                    Base64.getDecoder().decode(encoded.toString())))) {
                return objects.readObject();
            }
        }
    }

    private DorisSink dorisSink(Boolean enable2PC) {
        Map<String, Object> options = new HashMap<>();
        options.put("fenodes", "fe1:8030");
        options.put("username", "root");
        options.put("password", "");
        options.put("database", "test_db");
        options.put("table", "test_table");
        options.put("sink.label-prefix", "test_job");
        if (enable2PC != null) {
            options.put("sink.enable-2pc", enable2PC);
        }
        CatalogTable table =
                CatalogTable.of(
                        TableIdentifier.of("doris", "test_db", "test_table"),
                        TableSchema.builder()
                                .column(
                                        PhysicalColumn.of(
                                                "id", BasicType.INT_TYPE, 0, true, null, null))
                                .build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "");
        return new DorisSink(ReadonlyConfig.fromMap(options), table);
    }

    private DorisSinkConfig createSinkConfig(boolean directToBe, boolean enable2PC) {
        return createSinkConfig(directToBe, enable2PC, 3);
    }

    private DorisSinkConfig createSinkConfig(
            boolean directToBe, boolean enable2PC, int maxRetries) {
        Map<String, Object> options = new HashMap<>();
        options.put("fenodes", "fe1:8030");
        options.put("benodes", "be1:8040");
        options.put("direct_to_be", directToBe);
        options.put("sink.enable-2pc", enable2PC);
        options.put("sink.max-retries", maxRetries);
        options.put("username", "root");
        options.put("password", "");
        options.put("database", "test_db");
        options.put("table", "test_table");
        options.put("sink.label-prefix", "test_job");
        options.put("doris.config", createStreamLoadProperties());
        return DorisSinkConfig.of(ReadonlyConfig.fromMap(options));
    }

    private DorisSinkConfig createSinkConfigWithVisibilityTimeout(
            boolean directToBe, boolean enable2PC, long visibilityTimeoutMs) {
        Map<String, Object> options = new HashMap<>();
        options.put("fenodes", "fe1:8030");
        options.put("benodes", "be1:8040");
        options.put("direct_to_be", directToBe);
        options.put("sink.enable-2pc", enable2PC);
        options.put("sink.max-retries", 3);
        options.put("sink.visibility-timeout-ms", visibilityTimeoutMs);
        options.put("username", "root");
        options.put("password", "");
        options.put("database", "test_db");
        options.put("table", "test_table");
        options.put("sink.label-prefix", "test_job");
        options.put("doris.config", createStreamLoadProperties());
        return DorisSinkConfig.of(ReadonlyConfig.fromMap(options));
    }

    private DorisSinkConfig createMultiFrontendConfig(boolean directToBe, boolean enable2PC) {
        Map<String, Object> options = new HashMap<>();
        options.put("fenodes", "fe1:8030,fe2:8030");
        options.put("benodes", "be1:8040");
        options.put("direct_to_be", directToBe);
        options.put("sink.enable-2pc", enable2PC);
        options.put("sink.max-retries", 3);
        options.put("username", "root");
        options.put("password", "");
        options.put("database", "test_db");
        options.put("table", "test_table");
        options.put("sink.label-prefix", "test_job");
        options.put("doris.config", createStreamLoadProperties());
        return DorisSinkConfig.of(ReadonlyConfig.fromMap(options));
    }

    private DorisSinkConfig createRuntimeConfig(String frontend) {
        Map<String, Object> options = new HashMap<>();
        options.put("fenodes", frontend);
        options.put("benodes", "be1:8040");
        options.put("direct_to_be", true);
        options.put("sink.enable-2pc", true);
        options.put("sink.max-retries", 0);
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

    private CloseableHttpResponse successResponse() throws IOException {
        return responseWithStatus(
                200, "OK", new StringEntity("{\"status\":\"Success\",\"msg\":\"\"}"));
    }

    private CloseableHttpResponse loadStateResponse(String state) throws IOException {
        return responseWithStatus(
                200,
                "OK",
                new StringEntity(
                        String.format("{\"msg\":\"success\",\"code\":0,\"data\":\"%s\"}", state)));
    }

    private CloseableHttpResponse responseWithStatus(
            int statusCode, String reasonPhrase, StringEntity entity) throws IOException {
        CloseableHttpResponse response = mock(CloseableHttpResponse.class);
        when(response.getStatusLine())
                .thenReturn(
                        new BasicStatusLine(
                                new ProtocolVersion("HTTP", 1, 1), statusCode, reasonPhrase));
        when(response.getEntity()).thenReturn(entity);
        return response;
    }

    private HttpServer createRedirectServer(String location) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/api/test_db/_stream_load_2pc",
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
