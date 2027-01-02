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

import org.apache.seatunnel.shade.com.google.common.base.Strings;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.MultiTableFailurePolicy;
import org.apache.seatunnel.api.sink.DefaultSinkWriterContext;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableCommitInfo;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableSinkWriter;
import org.apache.seatunnel.api.sink.multitablesink.SinkIdentifier;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.common.utils.function.RunnableWithException;
import org.apache.seatunnel.connectors.doris.config.DorisSinkConfig;
import org.apache.seatunnel.connectors.doris.exception.DorisConnectorException;
import org.apache.seatunnel.connectors.doris.exception.DorisSchemaChangeException;
import org.apache.seatunnel.connectors.doris.rest.models.RespContent;
import org.apache.seatunnel.connectors.doris.schema.SchemaChangeManager;
import org.apache.seatunnel.connectors.doris.sink.LoadStatus;
import org.apache.seatunnel.connectors.doris.sink.committer.DorisCommitInfo;
import org.apache.seatunnel.connectors.doris.sink.committer.DorisCommitter;

import org.apache.http.HttpVersion;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.message.BasicStatusLine;
import org.apache.http.protocol.HttpContext;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Exercises writer label, recovery and lifecycle behavior through injected stream-load handles.
 * Label regressions inspect production construction and state rather than copying prefix logic.
 */
public class DorisSinkWriterTest {

    @Test
    void testTimerFlushRegisteredAndReopensLoadForNonTwoPhaseCommit() throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        when(frontendLoad.stopLoad()).thenReturn(successRespContent(1L));
        SinkWriter.Context context = mock(SinkWriter.Context.class);

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);

        DorisSinkWriter writer = null;
        try {
            writer =
                    new DorisSinkWriter(
                            context,
                            new ArrayList<>(),
                            mockCatalogTable(),
                            createSinkConfig(false, false),
                            "job_1",
                            factory);

            ArgumentCaptor<RunnableWithException> flushAction =
                    ArgumentCaptor.forClass(RunnableWithException.class);
            verify(context).registerFlushAction(flushAction.capture());

            flushAction.getValue().run();

            verify(frontendLoad, times(1)).stopLoad();
            verify(frontendLoad, times(2)).startLoad(anyString());
        } finally {
            if (writer != null) {
                writer.close();
            }
        }
    }

    @Test
    void testTimerFlushNotRegisteredForTwoPhaseCommit() throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        doNothing().when(frontendLoad).abortPreCommit(anyString(), anyLong());
        SinkWriter.Context context = mock(SinkWriter.Context.class);

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);

        DorisSinkWriter writer = null;
        try {
            writer =
                    new DorisSinkWriter(
                            context,
                            new ArrayList<>(),
                            mockCatalogTable(),
                            createSinkConfig(false, true),
                            "job_1",
                            factory);

            verify(context, never()).registerFlushAction(any());
        } finally {
            if (writer != null) {
                writer.close();
            }
        }
    }

    @Test
    void testInitializeLoadUsesFrontendWhenDirectToBeDisabled() throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        when(frontendLoad.stopLoad()).thenReturn(successRespContent(11L));

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);

        DorisSinkWriter writer = null;
        try {
            writer =
                    new DorisSinkWriter(
                            new DefaultSinkWriterContext(0, 1),
                            new ArrayList<>(),
                            mockCatalogTable(),
                            createSinkConfig(false, false),
                            "job_1",
                            factory);

            Assertions.assertEquals(
                    Collections.singletonList("fe1:8030"), factory.getCreatedHosts());
            verify(frontendLoad, times(1)).startLoad(anyString());
        } finally {
            if (writer != null) {
                writer.close();
            }
        }
    }

    @Test
    void testDirectToBeWithoutTwoPhaseCommitUsesBackendOnly() throws Exception {
        DorisStreamLoad backendLoad = mock(DorisStreamLoad.class);
        when(backendLoad.stopLoad()).thenReturn(successRespContent(12L));

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("be1:8040", backendLoad);

        DorisSinkWriter writer = null;
        try {
            writer =
                    new DorisSinkWriter(
                            new DefaultSinkWriterContext(0, 1),
                            new ArrayList<>(),
                            mockCatalogTable(),
                            createSinkConfig(true, false),
                            "job_1",
                            factory);

            Assertions.assertEquals(
                    Collections.singletonList("be1:8040"), factory.getCreatedHosts());
            verify(backendLoad, times(1)).startLoad(anyString());
        } finally {
            if (writer != null) {
                writer.close();
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
        "doris_label, doris_label",
        ", client_label",
        "'', client_label",
        "'   ', client_label"
    })
    void testDirectToBeUsesBackendForWriteButFrontendForTwoPhaseCommit(
            String responseLabel, String expectedLabel) throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        DorisStreamLoad backendLoad = mock(DorisStreamLoad.class);
        RespContent response = successRespContent(22L);
        response.setLabel(responseLabel);
        when(backendLoad.stopLoad()).thenReturn(response);
        when(backendLoad.getLabel()).thenReturn("client_label");
        when(backendLoad.getDb()).thenReturn("test_db");
        doNothing().when(frontendLoad).abortPreCommit(anyString(), anyLong());

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);
        factory.register("be1:8040", backendLoad);

        DorisSinkConfig config = createSinkConfig(true, true);
        DorisSinkWriter writer = null;
        try {
            writer =
                    new DorisSinkWriter(
                            new DefaultSinkWriterContext(0, 1),
                            new ArrayList<>(),
                            mockCatalogTable(),
                            config,
                            "job_1",
                            factory);

            Assertions.assertEquals(
                    Arrays.asList("fe1:8030", "be1:8040"), factory.getCreatedHosts());
            verify(frontendLoad, times(1)).abortPreCommit(anyString(), anyLong());
            verify(backendLoad, times(1)).startLoad(anyString());

            Optional<DorisCommitInfo> commitInfo = writer.prepareCommit();
            Assertions.assertTrue(commitInfo.isPresent());
            Assertions.assertEquals("fe1:8030", commitInfo.get().getHostPort());
            Assertions.assertEquals("test_db", commitInfo.get().getDb());
            Assertions.assertEquals(22L, commitInfo.get().getTxbID());
            Assertions.assertEquals(expectedLabel, commitInfo.get().getLabel());
            assertCommitAndVisibilityRequests(config, commitInfo.get(), expectedLabel);

            writer.abortPrepare();
            verify(frontendLoad, times(2)).abortPreCommit(anyString(), anyLong());
        } finally {
            if (writer != null) {
                writer.close();
            }
        }
    }

    private void assertCommitAndVisibilityRequests(
            DorisSinkConfig config, DorisCommitInfo info, String expectedLabel) throws IOException {
        CloseableHttpClient client = mock(CloseableHttpClient.class);
        CloseableHttpResponse committed = okResponse("{\"status\":\"Success\",\"msg\":\"\"}");
        CloseableHttpResponse visible = okResponse("{\"data\":\"VISIBLE\"}");
        when(client.execute(any(HttpUriRequest.class), any(HttpContext.class)))
                .thenReturn(committed, visible);
        new DorisCommitter(config, client).commit(Collections.singletonList(info));

        ArgumentCaptor<HttpUriRequest> requests = ArgumentCaptor.forClass(HttpUriRequest.class);
        verify(client, times(2)).execute(requests.capture(), any(HttpContext.class));
        HttpUriRequest commit = requests.getAllValues().get(0);
        Assertions.assertEquals("PUT", commit.getMethod());
        Assertions.assertEquals(
                "http://fe1:8030/api/test_db/_stream_load_2pc", commit.getURI().toString());
        Assertions.assertEquals("commit", commit.getFirstHeader("txn_operation").getValue());
        Assertions.assertEquals("22", commit.getFirstHeader("txn_id").getValue());
        HttpUriRequest poll = requests.getAllValues().get(1);
        Assertions.assertEquals("GET", poll.getMethod());
        Assertions.assertEquals(
                "http://fe1:8030/api/test_db/get_load_state?label=" + expectedLabel,
                poll.getURI().toString());
    }

    private CloseableHttpResponse okResponse(String json) throws IOException {
        CloseableHttpResponse response = mock(CloseableHttpResponse.class);
        when(response.getStatusLine())
                .thenReturn(new BasicStatusLine(HttpVersion.HTTP_1_1, 200, "OK"));
        when(response.getEntity()).thenReturn(new StringEntity(json));
        return response;
    }

    @Test
    void testDirectToBeClosesControlStreamLoadWhenBackendInitializationFails() throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        doNothing().when(frontendLoad).abortPreCommit(anyString(), anyLong());

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);
        factory.registerFailure("be1:8040", new IllegalStateException("be init failed"));

        Assertions.assertThrows(
                RuntimeException.class,
                () ->
                        new DorisSinkWriter(
                                new DefaultSinkWriterContext(0, 1),
                                new ArrayList<>(),
                                mockCatalogTable(),
                                createSinkConfig(true, true),
                                "job_1",
                                factory));

        verify(frontendLoad, times(1)).close();
    }

    @Test
    void testInitializeLoadClosesFailedStreamLoadWhenAbortPreCommitFails() throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        doThrow(new IllegalStateException("abort failed"))
                .when(frontendLoad)
                .abortPreCommit(anyString(), anyLong());

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);

        Assertions.assertThrows(
                RuntimeException.class,
                () ->
                        new DorisSinkWriter(
                                new DefaultSinkWriterContext(0, 1),
                                new ArrayList<>(),
                                mockCatalogTable(),
                                createSinkConfig(true, true),
                                "job_1",
                                factory));

        verify(frontendLoad, times(1)).close();
    }

    @Test
    void testApplySchemaChangeFlushesInFlightLoadBeforeAlterForNonTwoPhaseCommit()
            throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        when(frontendLoad.stopLoad()).thenReturn(successRespContent(31L));
        SchemaChangeManager schemaChangeManager = mock(SchemaChangeManager.class);

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);

        DorisSinkWriter writer = null;
        try {
            writer =
                    new DorisSinkWriter(
                            new DefaultSinkWriterContext(0, 1),
                            new ArrayList<>(),
                            mockCatalogTable(),
                            createSinkConfig(false, false),
                            "job_1",
                            factory);
            writer.setSchemaChangeManager(schemaChangeManager);

            writer.applySchemaChange(addColumnEvent());

            // The crux of the fix is the ordering: the in-flight load is closed (committing the
            // old-schema rows against the still-unaltered table) BEFORE the DDL is applied, and a
            // fresh load is reopened only AFTER the DDL. Assert the order across both mocks so a
            // regression such as "DDL -> stopLoad" (which would commit old-schema rows against the
            // new table structure) is caught, not just the call counts.
            InOrder inOrder = inOrder(frontendLoad, schemaChangeManager);
            inOrder.verify(frontendLoad).stopLoad();
            inOrder.verify(schemaChangeManager)
                    .applySchemaChange(any(TablePath.class), any(SchemaChangeEvent.class));
            inOrder.verify(frontendLoad).startLoad(anyString());
            // exactly one flush here (close() would add another for non-2PC, hence verify before
            // close), and a fresh load reopened (init load + the reopened one).
            verify(frontendLoad, times(1)).stopLoad();
            verify(frontendLoad, times(2)).startLoad(anyString());
        } finally {
            if (writer != null) {
                writer.close();
            }
        }
    }

    @Test
    void testApplySchemaChangeKeepsTransactionIntactForTwoPhaseCommit() throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        doNothing().when(frontendLoad).abortPreCommit(anyString(), anyLong());
        SchemaChangeManager schemaChangeManager = mock(SchemaChangeManager.class);

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);

        DorisSinkWriter writer = null;
        try {
            writer =
                    new DorisSinkWriter(
                            new DefaultSinkWriterContext(0, 1),
                            new ArrayList<>(),
                            mockCatalogTable(),
                            createSinkConfig(false, true),
                            "job_1",
                            factory);
            writer.setSchemaChangeManager(schemaChangeManager);

            writer.applySchemaChange(addColumnEvent());

            // 2PC must not flush mid-checkpoint: no extra stopLoad/startLoad, only the init load.
            verify(frontendLoad, never()).stopLoad();
            verify(frontendLoad, times(1)).startLoad(anyString());
            verify(schemaChangeManager, times(1))
                    .applySchemaChange(any(TablePath.class), any(SchemaChangeEvent.class));
        } finally {
            if (writer != null) {
                writer.close();
            }
        }
    }

    @Test
    void testApplySchemaChangeRejectsTwoPhaseCommitWithCsvFormat() throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        doNothing().when(frontendLoad).abortPreCommit(anyString(), anyLong());
        SchemaChangeManager schemaChangeManager = mock(SchemaChangeManager.class);

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);

        DorisSinkWriter writer = null;
        try {
            writer =
                    new DorisSinkWriter(
                            new DefaultSinkWriterContext(0, 1),
                            new ArrayList<>(),
                            mockCatalogTable(),
                            createSinkConfig(false, true, "csv"),
                            "job_1",
                            factory);
            writer.setSchemaChangeManager(schemaChangeManager);

            DorisSinkWriter schemaChangeWriter = writer;
            DorisSchemaChangeException exception =
                    Assertions.assertThrows(
                            DorisSchemaChangeException.class,
                            () -> schemaChangeWriter.applySchemaChange(addColumnEvent()));
            Assertions.assertTrue(exception.getMessage().contains("format=json"));

            verify(frontendLoad, never()).stopLoad();
            verify(frontendLoad, times(1)).startLoad(anyString());
            verify(schemaChangeManager, never())
                    .applySchemaChange(any(TablePath.class), any(SchemaChangeEvent.class));
        } finally {
            if (writer != null) {
                writer.close();
            }
        }
    }

    @Test
    void testSubWritersWithTheSameSinkTableGetDistinctTwoPhaseCommitLabels() throws Exception {
        DorisStreamLoad streamLoad = mock(DorisStreamLoad.class);
        doNothing().when(streamLoad).abortPreCommit(anyString(), anyLong());

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", streamLoad);

        DorisSinkWriter first = null;
        DorisSinkWriter second = null;
        try {
            first =
                    new DorisSinkWriter(
                            new DefaultSinkWriterContext(0, 1),
                            new ArrayList<>(),
                            mockCatalogTable(),
                            createSinkConfig(false, true),
                            "job_1",
                            "source_a",
                            factory);
            second =
                    new DorisSinkWriter(
                            new DefaultSinkWriterContext(0, 1),
                            new ArrayList<>(),
                            mockCatalogTable(),
                            createSinkConfig(false, true),
                            "job_1",
                            "source_b",
                            factory);

            ArgumentCaptor<String> labelCaptor = ArgumentCaptor.forClass(String.class);
            verify(streamLoad, times(2)).startLoad(labelCaptor.capture());
            List<String> labels = labelCaptor.getAllValues();
            Assertions.assertEquals(2, labels.size());
            Assertions.assertNotEquals(labels.get(0), labels.get(1));
        } finally {
            if (first != null) {
                first.close();
            }
            if (second != null) {
                second.close();
            }
        }
    }

    @Test
    void testSameSourceTableKeepsTwoPhaseCommitLabelAcrossAttempts() throws Exception {
        DorisStreamLoad streamLoad = mock(DorisStreamLoad.class);
        doNothing().when(streamLoad).abortPreCommit(anyString(), anyLong());

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", streamLoad);

        DorisSinkWriter first = null;
        DorisSinkWriter second = null;
        try {
            first =
                    new DorisSinkWriter(
                            new DefaultSinkWriterContext(0, 1),
                            new ArrayList<>(),
                            mockCatalogTable(),
                            createSinkConfig(false, true),
                            "job_1",
                            "source_a",
                            factory);
            second =
                    new DorisSinkWriter(
                            new DefaultSinkWriterContext(0, 1),
                            new ArrayList<>(),
                            mockCatalogTable(),
                            createSinkConfig(false, true),
                            "job_1",
                            "source_a",
                            factory);

            ArgumentCaptor<String> labelCaptor = ArgumentCaptor.forClass(String.class);
            verify(streamLoad, times(2)).startLoad(labelCaptor.capture());
            List<String> labels = labelCaptor.getAllValues();
            Assertions.assertEquals(2, labels.size());
            Assertions.assertEquals(labels.get(0), labels.get(1));
            Assertions.assertEquals(
                    "test_job_test_db_test_table_job_1_0_82e71bb8_1", labels.get(0));
        } finally {
            if (first != null) {
                first.close();
            }
            if (second != null) {
                second.close();
            }
        }
    }

    @Test
    void testSubWritersWithTheSameSinkTableGetDistinctNonTwoPhaseCommitLabels() throws Exception {
        DorisStreamLoad streamLoad = mock(DorisStreamLoad.class);
        when(streamLoad.stopLoad()).thenReturn(successRespContent(1L));

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", streamLoad);

        DorisSinkWriter first = null;
        DorisSinkWriter second = null;
        try {
            first =
                    new DorisSinkWriter(
                            new DefaultSinkWriterContext(0, 1),
                            new ArrayList<>(),
                            mockCatalogTable(),
                            createSinkConfig(false, false),
                            "job_1",
                            "source_a",
                            factory);
            second =
                    new DorisSinkWriter(
                            new DefaultSinkWriterContext(0, 1),
                            new ArrayList<>(),
                            mockCatalogTable(),
                            createSinkConfig(false, false),
                            "job_1",
                            "source_b",
                            factory);

            ArgumentCaptor<String> labelCaptor = ArgumentCaptor.forClass(String.class);
            verify(streamLoad, times(2)).startLoad(labelCaptor.capture());
            List<String> labels = labelCaptor.getAllValues();
            Assertions.assertEquals(2, labels.size());
            Assertions.assertNotEquals(labels.get(0), labels.get(1));
        } finally {
            if (first != null) {
                first.close();
            }
            if (second != null) {
                second.close();
            }
        }
    }

    @Test
    void testRestoreAbortsTwoPhaseCommitLabelsWithThePersistedPrefix() throws Exception {
        DorisStreamLoad streamLoad = mock(DorisStreamLoad.class);
        doNothing().when(streamLoad).abortPreCommit(anyString(), anyLong());

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", streamLoad);

        List<DorisSinkState> state =
                Collections.singletonList(new DorisSinkState("persisted_label_prefix", 7L));
        DorisSinkWriter writer = null;
        try {
            writer =
                    new DorisSinkWriter(
                            new DefaultSinkWriterContext(0, 1),
                            state,
                            mockCatalogTable(),
                            createSinkConfig(false, true),
                            "job_1",
                            "source_a",
                            factory);

            verify(streamLoad).abortPreCommit("persisted_label_prefix", 8L);
            ArgumentCaptor<String> labelCaptor = ArgumentCaptor.forClass(String.class);
            verify(streamLoad).startLoad(labelCaptor.capture());
            Assertions.assertFalse(labelCaptor.getValue().startsWith("persisted_label_prefix"));
        } finally {
            if (writer != null) {
                writer.close();
            }
        }
    }

    /**
     * Detects unbounded prefixes and lost identity suffixes while preserving fitting labels and the
     * existing character policy. Production writer state and generated labels provide the oracle.
     */
    @Test
    void testLongAsciiPrefixesAreBoundedWithoutChangingOtherLabelPolicies() throws Exception {
        for (boolean enable2PC : new boolean[] {false, true}) {
            int budget = enable2PC ? 107 : 92;
            String suffix = "_db_t_1_0_82e71bb8";
            String atBoundary = "client:-" + Strings.repeat("a", budget - suffix.length() - 8);
            Assertions.assertEquals(atBoundary + suffix, labelPrefixForTest(atBoundary, enable2PC));

            String bounded = labelPrefixForTest(atBoundary + "b", enable2PC);
            Assertions.assertEquals(budget, bounded.length());
            Assertions.assertTrue(bounded.startsWith("client:-"));
            Assertions.assertTrue(bounded.matches("[-_A-Za-z0-9:]+"));
            Assertions.assertEquals(bounded, labelPrefixForTest(atBoundary + "b", enable2PC));
            Assertions.assertNotEquals(bounded, labelPrefixForTest(atBoundary + "c", enable2PC));
            Assertions.assertTrue(
                    new LabelGenerator(bounded, enable2PC).generateLabel(Long.MIN_VALUE).length()
                            <= 128);
            if (!enable2PC) {
                LabelGenerator generator = new LabelGenerator(bounded, false);
                Set<String> labels = new HashSet<>();
                for (int i = 0; i < 100; i++) {
                    String label = generator.generateLabel(0);
                    Assertions.assertTrue(label.length() <= 128);
                    Assertions.assertTrue(labels.add(label), label);
                }
            }
            for (String invalidOrUnicode :
                    new String[] {"bad$" + Strings.repeat("x", 120), Strings.repeat("表", 120)}) {
                Assertions.assertEquals(
                        invalidOrUnicode + suffix, labelPrefixForTest(invalidOrUnicode, enable2PC));
            }
        }
    }

    /**
     * Requires legacy and active cleanup before each repeated old-state restore, then checks that
     * newly saved active state needs only one cleanup before the next load is opened.
     */
    @Test
    void testRepeatedRestoreCleansLegacyAndBoundedPrefixesBeforeStartingLoad() throws Exception {
        DorisStreamLoad streamLoad = mock(DorisStreamLoad.class);
        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", streamLoad);
        DorisSinkConfig config = createSinkConfig(false, true);
        config.setLabelPrefix(Strings.repeat("j", 120));
        List<DorisSinkState> legacy =
                Collections.singletonList(new DorisSinkState("persisted_label_prefix", 7));
        String active = null;
        List<DorisSinkState> updated = null;
        InOrder order = inOrder(streamLoad);
        for (int attempt = 0; attempt < 2; attempt++) {
            DorisSinkWriter writer =
                    new DorisSinkWriter(
                            new DefaultSinkWriterContext(0, 1),
                            legacy,
                            mockCatalogTable(),
                            config,
                            "1",
                            "source_a",
                            factory);
            try {
                if (active == null) {
                    ArgumentCaptor<String> firstLabel = ArgumentCaptor.forClass(String.class);
                    verify(streamLoad).startLoad(firstLabel.capture());
                    String label = firstLabel.getValue();
                    active = label.substring(0, label.lastIndexOf('_'));
                    Assertions.assertEquals(107, active.length());
                }
                order.verify(streamLoad).abortPreCommit("persisted_label_prefix", 8L);
                order.verify(streamLoad).abortPreCommit(active, 8L);
                order.verify(streamLoad).startLoad(active + "_8");
                if (attempt == 1) {
                    updated = writer.snapshotState(8);
                    Assertions.assertEquals(active, updated.get(0).getLabelPrefix());
                    order.verify(streamLoad).startLoad(active + "_9");
                }
            } finally {
                writer.close();
            }
        }
        DorisSinkWriter restored =
                new DorisSinkWriter(
                        new DefaultSinkWriterContext(0, 1),
                        updated,
                        mockCatalogTable(),
                        config,
                        "1",
                        "source_a",
                        factory);
        try {
            order.verify(streamLoad).abortPreCommit(active, 9L);
            order.verify(streamLoad).startLoad(active + "_9");
            verify(streamLoad, times(1)).abortPreCommit(active, 9L);
        } finally {
            restored.close();
        }
    }

    /**
     * Fails if an active-prefix cleanup exception is skipped or a restored load starts afterward.
     * The failed candidate handle must close while the exact legacy cleanup remains observable.
     */
    @Test
    void testBoundedPrefixAbortFailurePreventsStartingRestoredLoad() throws Exception {
        DorisSinkConfig config = createSinkConfig(false, true);
        config.setLabelPrefix(Strings.repeat("j", 120));
        String active = labelPrefixForTest(config.getLabelPrefix(), true);
        CatalogTable table = mockCatalogTable();
        when(table.getTablePath()).thenReturn(TablePath.of("db", "t"));
        DorisStreamLoad streamLoad = mock(DorisStreamLoad.class);
        doThrow(new IOException("bounded prefix abort failed"))
                .when(streamLoad)
                .abortPreCommit(active, 8L);
        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", streamLoad);
        Assertions.assertThrows(
                DorisConnectorException.class,
                () ->
                        new DorisSinkWriter(
                                new DefaultSinkWriterContext(0, 1),
                                Collections.singletonList(
                                        new DorisSinkState("persisted_label_prefix", 7)),
                                table,
                                config,
                                "1",
                                "source_a",
                                factory));
        verify(streamLoad).abortPreCommit("persisted_label_prefix", 8L);
        verify(streamLoad).close();
        verify(streamLoad, never()).startLoad(anyString());
    }

    @Test
    void testTimestampTzZoneWarningNamesColumnsAndJvmZoneWhenZoneUnset() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "created_at", "updated_at", "local_ts"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.LONG_TYPE,
                            LocalTimeType.OFFSET_DATE_TIME_TYPE,
                            LocalTimeType.OFFSET_DATE_TIME_TYPE,
                            LocalTimeType.LOCAL_DATE_TIME_TYPE
                        });

        Optional<String> warning =
                DorisSinkWriter.timestampTzZoneWarning(
                        TablePath.of("db", "orders"), rowType, null, ZoneId.of("UTC"));

        Assertions.assertTrue(warning.isPresent());
        Assertions.assertTrue(warning.get().contains("db.orders"), warning.get());
        Assertions.assertTrue(warning.get().contains("[created_at, updated_at]"), warning.get());
        Assertions.assertTrue(warning.get().contains("JVM default zone UTC"), warning.get());
        Assertions.assertFalse(warning.get().contains("local_ts"), warning.get());
    }

    @Test
    void testNoTimestampTzZoneWarningWhenZoneSetOrNoTimestampTzColumn() {
        SeaTunnelRowType withTz =
                new SeaTunnelRowType(
                        new String[] {"created_at"},
                        new SeaTunnelDataType<?>[] {LocalTimeType.OFFSET_DATE_TIME_TYPE});
        SeaTunnelRowType withoutTz =
                new SeaTunnelRowType(
                        new String[] {"id", "local_ts"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.LONG_TYPE, LocalTimeType.LOCAL_DATE_TIME_TYPE
                        });
        TablePath tablePath = TablePath.of("db", "orders");

        Assertions.assertFalse(
                DorisSinkWriter.timestampTzZoneWarning(
                                tablePath, withTz, ZoneId.of("Asia/Shanghai"), ZoneId.of("UTC"))
                        .isPresent());
        Assertions.assertFalse(
                DorisSinkWriter.timestampTzZoneWarning(tablePath, withoutTz, null, ZoneId.of("UTC"))
                        .isPresent());
    }

    @Test
    void testTimestampTzZoneWarningFindsNestedColumns() {
        SeaTunnelRowType payload =
                new SeaTunnelRowType(
                        new String[] {"name", "created_at"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.STRING_TYPE, LocalTimeType.OFFSET_DATE_TIME_TYPE
                        });
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "payload", "events", "attrs"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.LONG_TYPE,
                            payload,
                            ArrayType.OFFSET_DATE_TIME_ARRAY_TYPE,
                            new MapType<>(
                                    BasicType.STRING_TYPE, LocalTimeType.OFFSET_DATE_TIME_TYPE)
                        });

        Optional<String> warning =
                DorisSinkWriter.timestampTzZoneWarning(
                        TablePath.of("db", "orders"), rowType, null, ZoneId.of("UTC"));

        Assertions.assertTrue(warning.isPresent());
        Assertions.assertTrue(
                warning.get().contains("[payload.created_at, events[], attrs.<value>]"),
                warning.get());
    }

    @Test
    void testTimestampTzZoneWarningLoggedOnceWhenWriterCreatedWithTimestampTzColumn()
            throws Exception {
        List<String> warnings =
                captureTimestampTzZoneWarnings(
                        () -> {
                            DorisSinkWriter writer =
                                    new DorisSinkWriter(
                                            new DefaultSinkWriterContext(0, 1),
                                            new ArrayList<>(),
                                            mockCatalogTable(timestampTzColumn("created_at")),
                                            createSinkConfig(false, false),
                                            "job_1",
                                            frontendOnlyFactory());
                            try {
                                writer.setSchemaChangeManager(mock(SchemaChangeManager.class));
                                writer.applySchemaChange(addTimestampTzColumnEvent("updated_at"));
                            } finally {
                                writer.close();
                            }
                        });

        Assertions.assertEquals(1, warnings.size(), warnings.toString());
        Assertions.assertTrue(
                warnings.get(0)
                        .contains("test_db.test_table has TIMESTAMP_TZ columns [created_at]"),
                warnings.get(0));
    }

    @Test
    void testTimestampTzZoneWarningLoggedOnceWhenSchemaChangeAddsTimestampTzColumn()
            throws Exception {
        List<String> warnings =
                captureTimestampTzZoneWarnings(
                        () -> {
                            DorisSinkWriter writer =
                                    new DorisSinkWriter(
                                            new DefaultSinkWriterContext(0, 1),
                                            new ArrayList<>(),
                                            mockCatalogTable(),
                                            createSinkConfig(false, false),
                                            "job_1",
                                            frontendOnlyFactory());
                            try {
                                writer.setSchemaChangeManager(mock(SchemaChangeManager.class));
                                writer.applySchemaChange(addColumnEvent());
                                writer.applySchemaChange(addTimestampTzColumnEvent("created_at"));
                                writer.applySchemaChange(addTimestampTzColumnEvent("updated_at"));
                            } finally {
                                writer.close();
                            }
                        });

        Assertions.assertEquals(1, warnings.size(), warnings.toString());
        Assertions.assertTrue(
                warnings.get(0).contains("TIMESTAMP_TZ columns [created_at]"), warnings.get(0));
    }

    @Test
    void testNoTimestampTzZoneWarningLoggedWhenZoneConfigured() throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put("sink.datetime-timezone", "Asia/Shanghai");
        List<String> warnings =
                captureTimestampTzZoneWarnings(
                        () ->
                                new DorisSinkWriter(
                                                new DefaultSinkWriterContext(0, 1),
                                                new ArrayList<>(),
                                                mockCatalogTable(timestampTzColumn("created_at")),
                                                createSinkConfig(false, false, "json", options),
                                                "job_1",
                                                frontendOnlyFactory())
                                        .close());

        Assertions.assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void testPrepareCommitFailurePreservedAcrossRetriesNonTwoPhaseCommit() throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        RespContent failed = failedRespContent("DATA_QUALITY_ERROR", "http://be1/error_url");
        when(frontendLoad.stopLoad()).thenReturn(failed, null, null);

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);

        DorisSinkWriter writer =
                new DorisSinkWriter(
                        new DefaultSinkWriterContext(0, 1),
                        new ArrayList<>(),
                        mockCatalogTable(),
                        createSinkConfig(false, false),
                        "job_1",
                        factory);

        DorisConnectorException first =
                Assertions.assertThrows(DorisConnectorException.class, writer::prepareCommit);
        DorisConnectorException second =
                Assertions.assertThrows(DorisConnectorException.class, writer::prepareCommit);
        DorisConnectorException third =
                Assertions.assertThrows(DorisConnectorException.class, writer::prepareCommit);
        DorisConnectorException snapshotErr =
                Assertions.assertThrows(
                        DorisConnectorException.class, () -> writer.snapshotState(1L));
        AtomicBoolean subsequentLifecycleClosed = new AtomicBoolean(false);
        IOException closeErr = null;
        for (Closeable lifecycle :
                Arrays.<Closeable>asList(
                        writer::close, () -> subsequentLifecycleClosed.set(true))) {
            try {
                lifecycle.close();
            } catch (IOException e) {
                closeErr = e;
            }
        }

        Assertions.assertTrue(first.getMessage().contains("DATA_QUALITY_ERROR"));
        Assertions.assertSame(first, second);
        Assertions.assertSame(first, third);
        Assertions.assertSame(first, snapshotErr);
        Assertions.assertNotNull(closeErr);
        Assertions.assertSame(first, closeErr.getCause());
        Assertions.assertTrue(subsequentLifecycleClosed.get());
        verify(frontendLoad, times(1)).stopLoad();
        verify(frontendLoad, times(1)).close();
    }

    @Test
    void testPrepareCommitFailurePreservedAcrossRetriesTwoPhaseCommit() throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        DorisStreamLoad backendLoad = mock(DorisStreamLoad.class);
        RespContent failed = failedRespContent("2PC_LOAD_FAILED", "http://be1/2pc_err");
        when(backendLoad.stopLoad()).thenReturn(failed, null, null);
        doNothing().when(frontendLoad).abortPreCommit(anyString(), anyLong());

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);
        factory.register("be1:8040", backendLoad);

        DorisSinkWriter writer =
                new DorisSinkWriter(
                        new DefaultSinkWriterContext(0, 1),
                        new ArrayList<>(),
                        mockCatalogTable(),
                        createSinkConfig(true, true),
                        "job_1",
                        factory);

        DorisConnectorException first =
                Assertions.assertThrows(DorisConnectorException.class, writer::prepareCommit);
        DorisConnectorException second =
                Assertions.assertThrows(DorisConnectorException.class, writer::prepareCommit);
        DorisConnectorException snapshotErr =
                Assertions.assertThrows(
                        DorisConnectorException.class, () -> writer.snapshotState(1L));
        writer.close();

        Assertions.assertTrue(first.getMessage().contains("2PC_LOAD_FAILED"));
        Assertions.assertSame(first, second);
        Assertions.assertSame(first, snapshotErr);
        verify(backendLoad, times(1)).stopLoad();
        verify(backendLoad, times(1)).close();
        verify(frontendLoad, times(1)).close();
    }

    @Test
    void testPrepareCommitIOExceptionPreservedAcrossRetries() throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        IOException ioFailure = new IOException("connection reset during stopLoad");
        when(frontendLoad.stopLoad()).thenThrow(ioFailure).thenReturn(null);

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);

        DorisSinkWriter writer =
                new DorisSinkWriter(
                        new DefaultSinkWriterContext(0, 1),
                        new ArrayList<>(),
                        mockCatalogTable(),
                        createSinkConfig(false, false),
                        "job_1",
                        factory);

        IOException first = Assertions.assertThrows(IOException.class, writer::prepareCommit);
        RuntimeException second =
                Assertions.assertThrows(RuntimeException.class, writer::prepareCommit);
        IOException closeErr = Assertions.assertThrows(IOException.class, writer::close);

        Assertions.assertSame(ioFailure, first);
        Assertions.assertSame(ioFailure, second.getCause());
        Assertions.assertSame(ioFailure, closeErr.getCause());
        verify(frontendLoad, times(1)).stopLoad();
        verify(frontendLoad, times(1)).close();
    }

    @Test
    void testWriteBatchFlushFailurePreservedOnRetry() throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        RespContent failed = failedRespContent("BATCH_FLUSH_BAD_DATA", "http://be1/batch_err");
        when(frontendLoad.getRecordCount()).thenReturn(1L, 2L);
        when(frontendLoad.stopLoad()).thenReturn(failed, null);

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);

        Map<String, Object> extra = new HashMap<>();
        extra.put("doris.batch.size", 2);
        DorisSinkWriter writer =
                new DorisSinkWriter(
                        new DefaultSinkWriterContext(0, 1),
                        new ArrayList<>(),
                        mockCatalogTable(),
                        createSinkConfig(false, false, "json", extra),
                        "job_1",
                        factory);

        writer.write(new SeaTunnelRow(new Object[] {1L}));
        DorisConnectorException first =
                Assertions.assertThrows(
                        DorisConnectorException.class,
                        () -> writer.write(new SeaTunnelRow(new Object[] {2L})));
        DorisConnectorException retry =
                Assertions.assertThrows(
                        DorisConnectorException.class,
                        () -> writer.write(new SeaTunnelRow(new Object[] {2L})));
        IOException closeErr = Assertions.assertThrows(IOException.class, writer::close);

        Assertions.assertTrue(first.getMessage().contains("BATCH_FLUSH_BAD_DATA"));
        Assertions.assertSame(first, retry);
        Assertions.assertSame(first, closeErr.getCause());
        verify(frontendLoad, times(2)).writeRecord(any(byte[].class));
        verify(frontendLoad, times(1)).stopLoad();
        verify(frontendLoad, times(1)).close();
    }

    @Test
    void testMultiTableSinkWriterIsolatesFailedDorisTableWithRetriesEnabled() throws Exception {
        DorisStreamLoad failedLoad = mock(DorisStreamLoad.class);
        when(failedLoad.stopLoad())
                .thenReturn(
                        failedRespContent("TOO_MANY_FILTERED_ROWS", "http://be1/t_bad"),
                        null,
                        null,
                        null);
        doNothing().when(failedLoad).abortPreCommit(anyString(), anyLong());

        DorisStreamLoad healthyLoad = mock(DorisStreamLoad.class);
        RespContent okResp = successRespContent(99L);
        when(healthyLoad.stopLoad()).thenReturn(okResp);
        when(healthyLoad.getDb()).thenReturn("test_db");
        when(healthyLoad.getLabel()).thenReturn("healthy_label");
        doNothing().when(healthyLoad).abortPreCommit(anyString(), anyLong());

        RecordingStreamLoadFactory failedFactory = new RecordingStreamLoadFactory();
        failedFactory.register("fe1:8030", failedLoad);
        RecordingStreamLoadFactory healthyFactory = new RecordingStreamLoadFactory();
        healthyFactory.register("fe1:8030", healthyLoad);

        DorisSinkWriter failedWriter =
                new DorisSinkWriter(
                        new DefaultSinkWriterContext(0, 1),
                        new ArrayList<>(),
                        mockCatalogTable(),
                        createSinkConfig(false, true),
                        "job_mt",
                        "test_db.t_bad",
                        failedFactory);
        DorisSinkWriter healthyWriter =
                new DorisSinkWriter(
                        new DefaultSinkWriterContext(0, 1),
                        new ArrayList<>(),
                        mockCatalogTable(),
                        createSinkConfig(false, true),
                        "job_mt",
                        "test_db.t_ok",
                        healthyFactory);

        Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> writers = new HashMap<>();
        Map<SinkIdentifier, SinkWriter.Context> contexts = new HashMap<>();
        SinkIdentifier badId = SinkIdentifier.of("test_db.t_bad", 0);
        SinkIdentifier okId = SinkIdentifier.of("test_db.t_ok", 0);
        writers.put(badId, failedWriter);
        writers.put(okId, healthyWriter);
        contexts.put(badId, new DefaultSinkWriterContext(0, 1));
        contexts.put(okId, new DefaultSinkWriterContext(0, 1));

        MultiTableSinkWriter multiWriter =
                new MultiTableSinkWriter(
                        writers,
                        1,
                        contexts,
                        MultiTableFailurePolicy.CONTINUE_OTHER_TABLES,
                        JobMode.BATCH,
                        3,
                        0);

        SeaTunnelRow badRow = new SeaTunnelRow(new Object[] {1L});
        badRow.setTableId("test_db.t_bad");
        SeaTunnelRow okRow = new SeaTunnelRow(new Object[] {2L});
        okRow.setTableId("test_db.t_ok");
        multiWriter.write(badRow);
        multiWriter.write(okRow);

        Optional<MultiTableCommitInfo> commitInfo = multiWriter.prepareCommit(1L);
        Assertions.assertTrue(commitInfo.isPresent());
        Assertions.assertEquals(1, commitInfo.get().getCommitInfo().size());
        Assertions.assertTrue(commitInfo.get().getCommitInfo().containsKey(okId));
        Assertions.assertFalse(commitInfo.get().getCommitInfo().containsKey(badId));

        IOException closeError = Assertions.assertThrows(IOException.class, multiWriter::close);
        Assertions.assertTrue(
                closeError.getMessage().contains("[MULTI_TABLE_ISOLATED_FAILURE]"),
                closeError.getMessage());
        Assertions.assertTrue(
                closeError.getMessage().contains("test_db.t_bad"), closeError.getMessage());
        Assertions.assertTrue(
                closeError.getMessage().contains("TOO_MANY_FILTERED_ROWS"),
                closeError.getMessage());
        verify(failedLoad, times(1)).stopLoad();
        verify(failedLoad, times(1)).close();
        verify(healthyLoad, times(1)).close();
    }

    @Test
    void testTimerFlushFailurePreservedAcrossRetriesAndClose() throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        when(frontendLoad.stopLoad())
                .thenReturn(failedRespContent("TIMER_FLUSH_FAILED", "http://be1/timer"), null);
        SinkWriter.Context context = mock(SinkWriter.Context.class);

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);

        DorisSinkWriter writer =
                new DorisSinkWriter(
                        context,
                        new ArrayList<>(),
                        mockCatalogTable(),
                        createSinkConfig(false, false),
                        "job_1",
                        factory);

        ArgumentCaptor<RunnableWithException> flushAction =
                ArgumentCaptor.forClass(RunnableWithException.class);
        verify(context).registerFlushAction(flushAction.capture());

        DorisConnectorException first =
                Assertions.assertThrows(
                        DorisConnectorException.class, () -> flushAction.getValue().run());
        DorisConnectorException retry =
                Assertions.assertThrows(
                        DorisConnectorException.class, () -> flushAction.getValue().run());
        DorisConnectorException prepareErr =
                Assertions.assertThrows(DorisConnectorException.class, writer::prepareCommit);
        IOException closeErr = Assertions.assertThrows(IOException.class, writer::close);

        Assertions.assertTrue(first.getMessage().contains("TIMER_FLUSH_FAILED"));
        Assertions.assertSame(first, retry);
        Assertions.assertSame(first, prepareErr);
        Assertions.assertSame(first, closeErr.getCause());
        verify(frontendLoad, times(1)).stopLoad();
        verify(frontendLoad, times(1)).startLoad(anyString());
        verify(frontendLoad, times(1)).close();
    }

    @Test
    void testApplySchemaChangeFlushFailurePreservedWithoutApplyingDdl() throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        when(frontendLoad.stopLoad())
                .thenReturn(failedRespContent("PRE_DDL_FLUSH_FAILED", "http://be1/ddl"), null);
        SchemaChangeManager schemaChangeManager = mock(SchemaChangeManager.class);

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);

        DorisSinkWriter writer =
                new DorisSinkWriter(
                        new DefaultSinkWriterContext(0, 1),
                        new ArrayList<>(),
                        mockCatalogTable(),
                        createSinkConfig(false, false),
                        "job_1",
                        factory);
        writer.setSchemaChangeManager(schemaChangeManager);

        DorisConnectorException first =
                Assertions.assertThrows(
                        DorisConnectorException.class,
                        () -> writer.applySchemaChange(addColumnEvent()));
        DorisConnectorException retry =
                Assertions.assertThrows(
                        DorisConnectorException.class,
                        () -> writer.applySchemaChange(addColumnEvent()));
        IOException closeErr = Assertions.assertThrows(IOException.class, writer::close);

        Assertions.assertSame(first, retry);
        Assertions.assertSame(first, closeErr.getCause());
        verify(schemaChangeManager, never())
                .applySchemaChange(any(TablePath.class), any(SchemaChangeEvent.class));
        verify(frontendLoad, times(1)).stopLoad();
        verify(frontendLoad, times(1)).close();
    }

    @Test
    void testClosePreservesPrimaryFailureWithSuppressedCloseErrorAndClosesAllHandles()
            throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        when(frontendLoad.stopLoad())
                .thenReturn(failedRespContent("PRIMARY_FLUSH_ERR", "http://be1/primary"));
        IOException closeFailure = new IOException("http client close error");
        doThrow(closeFailure).when(frontendLoad).close();

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);

        DorisSinkWriter writer =
                new DorisSinkWriter(
                        new DefaultSinkWriterContext(0, 1),
                        new ArrayList<>(),
                        mockCatalogTable(),
                        createSinkConfig(false, false),
                        "job_1",
                        factory);

        IOException thrown = Assertions.assertThrows(IOException.class, writer::close);
        Assertions.assertInstanceOf(DorisConnectorException.class, thrown.getCause());
        Assertions.assertTrue(thrown.getCause().getMessage().contains("PRIMARY_FLUSH_ERR"));
        Assertions.assertEquals(1, thrown.getSuppressed().length);
        Assertions.assertSame(closeFailure, thrown.getSuppressed()[0]);

        // Also verify direct-to-BE 2PC closes controlStreamLoad even if dataStreamLoad.close fails.
        DorisStreamLoad feControl = mock(DorisStreamLoad.class);
        DorisStreamLoad beData = mock(DorisStreamLoad.class);
        doNothing().when(feControl).abortPreCommit(anyString(), anyLong());
        IOException beCloseFailure = new IOException("be close failed");
        doThrow(beCloseFailure).when(beData).close();

        RecordingStreamLoadFactory twoPcFactory = new RecordingStreamLoadFactory();
        twoPcFactory.register("fe1:8030", feControl);
        twoPcFactory.register("be1:8040", beData);

        DorisSinkWriter twoPcWriter =
                new DorisSinkWriter(
                        new DefaultSinkWriterContext(0, 1),
                        new ArrayList<>(),
                        mockCatalogTable(),
                        createSinkConfig(true, true),
                        "job_2",
                        twoPcFactory);

        IOException twoPcCloseError =
                Assertions.assertThrows(IOException.class, twoPcWriter::close);
        Assertions.assertSame(beCloseFailure, twoPcCloseError);
        verify(beData, times(1)).close();
        verify(feControl, times(1)).close();
    }

    @Test
    void testEmptyCheckpointReturnsEmptyWithoutRecordingFailure() throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        when(frontendLoad.stopLoad()).thenReturn(null);
        doNothing().when(frontendLoad).abortPreCommit(anyString(), anyLong());

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);

        DorisSinkWriter writer =
                new DorisSinkWriter(
                        new DefaultSinkWriterContext(0, 1),
                        new ArrayList<>(),
                        mockCatalogTable(),
                        createSinkConfig(false, true),
                        "job_empty",
                        factory);

        Assertions.assertFalse(writer.prepareCommit().isPresent());
        Assertions.assertEquals(1, writer.snapshotState(1L).size());
        writer.close();
        verify(frontendLoad, times(1)).stopLoad();
        verify(frontendLoad, times(2)).startLoad(anyString());
        verify(frontendLoad, times(1)).close();
    }

    @Test
    void testBackgroundCheckDoneFailureRethrownDirectlyAcrossLifecycle() throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        CountDownLatch checkDonePolled = new CountDownLatch(1);
        when(frontendLoad.getLoadFailedMsg())
                .thenAnswer(
                        invocation -> {
                            checkDonePolled.countDown();
                            return "BACKGROUND_STREAM_ABORTED";
                        });

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);

        Map<String, Object> extra = new HashMap<>();
        extra.put("sink.check-interval", 50);
        DorisSinkWriter writer =
                new DorisSinkWriter(
                        new DefaultSinkWriterContext(0, 1),
                        new ArrayList<>(),
                        mockCatalogTable(),
                        createSinkConfig(false, false, "json", extra),
                        "job_bg",
                        factory);

        boolean closed = false;
        try {
            Assertions.assertTrue(
                    checkDonePolled.await(5, TimeUnit.SECONDS),
                    "Expected background checkDone task to run");
            long deadline = System.currentTimeMillis() + 5000;
            DorisConnectorException observed = null;
            while (System.currentTimeMillis() < deadline) {
                try {
                    writer.snapshotState(1L);
                    Thread.sleep(20);
                } catch (DorisConnectorException e) {
                    observed = e;
                    break;
                }
            }
            Assertions.assertNotNull(
                    observed, "Expected checkDone to record DorisConnectorException");
            Assertions.assertTrue(observed.getMessage().contains("BACKGROUND_STREAM_ABORTED"));

            DorisConnectorException prepareErr =
                    Assertions.assertThrows(DorisConnectorException.class, writer::prepareCommit);
            DorisConnectorException writeErr =
                    Assertions.assertThrows(
                            DorisConnectorException.class,
                            () -> writer.write(new SeaTunnelRow(new Object[] {1L})));
            closed = true;
            IOException closeErr = Assertions.assertThrows(IOException.class, writer::close);

            Assertions.assertSame(observed, prepareErr);
            Assertions.assertSame(observed, writeErr);
            Assertions.assertSame(observed, closeErr.getCause());
            verify(frontendLoad, never()).stopLoad();
            verify(frontendLoad, times(1)).close();
        } finally {
            if (!closed) {
                try {
                    writer.close();
                } catch (Throwable ignored) {
                    // Best-effort cleanup if an assertion failed before close().
                }
            }
        }
    }

    @Test
    void testCheckerFailureWinsAtomicallyOverConcurrentFlushFailure() throws Exception {
        DorisStreamLoad streamLoad = mock(DorisStreamLoad.class);
        CountDownLatch enteredStopLoad = new CountDownLatch(1);
        CountDownLatch releaseStopLoad = new CountDownLatch(1);
        CountDownLatch checkerPolled = new CountDownLatch(1);

        when(streamLoad.getLoadFailedMsg())
                .thenAnswer(
                        invocation -> {
                            if (enteredStopLoad.getCount() > 0) {
                                return null;
                            }
                            checkerPolled.countDown();
                            return "CHECKER_FIRST_FAILURE";
                        });
        when(streamLoad.stopLoad())
                .thenAnswer(
                        invocation -> {
                            enteredStopLoad.countDown();
                            Assertions.assertTrue(
                                    releaseStopLoad.await(5, TimeUnit.SECONDS),
                                    "Timed out waiting for checkDone to record first failure");
                            return failedRespContent("LATER_FLUSH_FAILURE", "http://be1/late");
                        });

        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", streamLoad);

        Map<String, Object> fastCheck = new HashMap<>();
        fastCheck.put("sink.check-interval", 20);
        DorisSinkWriter writer =
                new DorisSinkWriter(
                        new DefaultSinkWriterContext(0, 1),
                        new ArrayList<>(),
                        mockCatalogTable(),
                        createSinkConfig(false, false, "json", fastCheck),
                        "job_race_checker",
                        factory);

        ExecutorService writerExecutor = Executors.newSingleThreadExecutor();
        boolean closed = false;
        try {
            Future<Throwable> racingCommit =
                    writerExecutor.submit(
                            () -> {
                                try {
                                    writer.prepareCommit();
                                    return null;
                                } catch (Throwable t) {
                                    return t;
                                }
                            });

            Assertions.assertTrue(
                    enteredStopLoad.await(5, TimeUnit.SECONDS),
                    "Expected writer thread to enter stopLoad()");
            Assertions.assertTrue(
                    checkerPolled.await(5, TimeUnit.SECONDS),
                    "Expected background checkDone() to poll while stopLoad() is in flight");
            long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (writer.getLoadException() == null && System.nanoTime() < deadlineNanos) {
                Thread.sleep(10);
            }
            Exception winningCause = writer.getLoadException();
            Assertions.assertNotNull(
                    winningCause, "Expected checkDone() to record the first failure");
            Assertions.assertInstanceOf(DorisConnectorException.class, winningCause);
            Assertions.assertTrue(winningCause.getMessage().contains("CHECKER_FIRST_FAILURE"));

            releaseStopLoad.countDown();
            Throwable racingResult = racingCommit.get(5, TimeUnit.SECONDS);
            Assertions.assertSame(winningCause, racingResult);

            DorisConnectorException retryErr =
                    Assertions.assertThrows(DorisConnectorException.class, writer::prepareCommit);
            DorisConnectorException snapshotErr =
                    Assertions.assertThrows(
                            DorisConnectorException.class, () -> writer.snapshotState(1L));
            closed = true;
            IOException closeErr = Assertions.assertThrows(IOException.class, writer::close);

            Assertions.assertSame(winningCause, retryErr);
            Assertions.assertSame(winningCause, snapshotErr);
            Assertions.assertSame(winningCause, closeErr.getCause());
            Assertions.assertSame(winningCause, writer.getLoadException());
        } finally {
            releaseStopLoad.countDown();
            writerExecutor.shutdownNow();
            if (!closed) {
                closeQuietly(writer);
            }
        }
    }

    @Test
    void testRealStreamLoadRejectionPreservedAcrossRetries() throws Exception {
        AtomicInteger dataRequests = new AtomicInteger();
        AtomicReference<String> requestMethod = new AtomicReference<>();
        AtomicReference<String> twoPhaseHeader = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        ExecutorService serverExecutor = Executors.newCachedThreadPool();
        DorisSinkWriter writer = null;
        try {
            server.setExecutor(serverExecutor);
            server.createContext(
                    "/api/test_db/test_table/_stream_load",
                    exchange -> {
                        byte[] body = exchange.getRequestBody().readAllBytes();
                        if (body.length == 0) {
                            writeJsonResponse(
                                    exchange,
                                    200,
                                    "{\"TxnId\":1,\"Status\":\"Success\",\"TwoPhaseCommit\":\"true\"}");
                            return;
                        }
                        requestMethod.set(exchange.getRequestMethod());
                        twoPhaseHeader.set(
                                exchange.getRequestHeaders().getFirst("two_phase_commit"));
                        dataRequests.incrementAndGet();
                        writeJsonResponse(
                                exchange,
                                200,
                                "{\"TxnId\":101,\"Status\":\"Fail\",\"TwoPhaseCommit\":\"true\","
                                        + "\"Message\":\"[DATA_QUALITY_ERROR]too many filtered rows\","
                                        + "\"ErrorURL\":\"http://127.0.0.1/error_log\"}");
                    });
            server.createContext(
                    "/api/test_db/_stream_load_2pc",
                    exchange -> {
                        exchange.getRequestBody().readAllBytes();
                        writeJsonResponse(exchange, 200, "{\"status\":\"Success\",\"msg\":\"OK\"}");
                    });
            server.start();

            String feNode = "127.0.0.1:" + server.getAddress().getPort();
            writer =
                    new DorisSinkWriter(
                            new DefaultSinkWriterContext(0, 1),
                            new ArrayList<>(),
                            mockCatalogTable(),
                            createRealHttpSinkConfig(feNode),
                            "job_real_2pc",
                            "test_db.test_table");

            writer.write(new SeaTunnelRow(new Object[] {1L}));
            DorisConnectorException first =
                    Assertions.assertThrows(DorisConnectorException.class, writer::prepareCommit);
            DorisConnectorException retry =
                    Assertions.assertThrows(DorisConnectorException.class, writer::prepareCommit);
            DorisSinkWriter finalWriter = writer;
            DorisConnectorException snapshotErr =
                    Assertions.assertThrows(
                            DorisConnectorException.class, () -> finalWriter.snapshotState(1L));

            Assertions.assertTrue(
                    first.getMessage().contains("DATA_QUALITY_ERROR"), first.getMessage());
            Assertions.assertSame(first, retry);
            Assertions.assertSame(first, snapshotErr);
            Assertions.assertEquals(1, dataRequests.get());
            Assertions.assertEquals("PUT", requestMethod.get());
            Assertions.assertEquals("true", twoPhaseHeader.get());
        } finally {
            closeQuietly(writer);
            server.stop(0);
            serverExecutor.shutdownNow();
        }
    }

    private static void closeQuietly(DorisSinkWriter writer) {
        if (writer == null) {
            return;
        }
        try {
            writer.close();
        } catch (Throwable ignored) {
            // Best-effort cleanup on early test failure.
        }
    }

    private DorisSinkConfig createRealHttpSinkConfig(String feNode) {
        Map<String, Object> options = new HashMap<>();
        options.put("fenodes", feNode);
        options.put("direct_to_be", false);
        options.put("sink.enable-2pc", true);
        options.put("username", "root");
        options.put("password", "");
        options.put("database", "test_db");
        options.put("table", "test_table");
        options.put("sink.label-prefix", "real_http_test");
        options.put("doris.config", createStreamLoadProperties("json"));
        return DorisSinkConfig.of(ReadonlyConfig.fromMap(options));
    }

    private static void writeJsonResponse(HttpExchange exchange, int statusCode, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(statusCode, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private DorisSinkConfig createSinkConfig(boolean directToBe, boolean enable2PC) {
        return createSinkConfig(directToBe, enable2PC, "json");
    }

    private DorisSinkConfig createSinkConfig(boolean directToBe, boolean enable2PC, String format) {
        return createSinkConfig(directToBe, enable2PC, format, Collections.emptyMap());
    }

    private DorisSinkConfig createSinkConfig(
            boolean directToBe,
            boolean enable2PC,
            String format,
            Map<String, Object> extraOptions) {
        Map<String, Object> options = new HashMap<>(extraOptions);
        options.put("fenodes", "fe1:8030");
        options.put("benodes", "be1:8040");
        options.put("direct_to_be", directToBe);
        options.put("sink.enable-2pc", enable2PC);
        options.put("username", "root");
        options.put("password", "");
        options.put("database", "test_db");
        options.put("table", "test_table");
        options.put("sink.label-prefix", "test_job");
        options.put("doris.config", createStreamLoadProperties(format));
        return DorisSinkConfig.of(ReadonlyConfig.fromMap(options));
    }

    private Map<String, String> createStreamLoadProperties(String format) {
        Map<String, String> properties = new HashMap<>();
        properties.put("format", format);
        properties.put("read_json_by_line", "true");
        return properties;
    }

    private CatalogTable mockCatalogTable() {
        TableSchema tableSchema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "id", BasicType.LONG_TYPE, (Long) null, true, null, null))
                        .build();
        CatalogTable catalogTable = mock(CatalogTable.class);
        when(catalogTable.getTablePath()).thenReturn(TablePath.of("test_db", "test_table"));
        when(catalogTable.getTableSchema()).thenReturn(tableSchema);
        when(catalogTable.getSeaTunnelRowType()).thenReturn(tableSchema.toPhysicalRowDataType());
        return catalogTable;
    }

    private AlterTableAddColumnEvent addColumnEvent() {
        return AlterTableAddColumnEvent.add(
                TableIdentifier.of("doris", "test_db", null, "test_table"),
                PhysicalColumn.of("age", BasicType.INT_TYPE, (Long) null, true, null, null));
    }

    private RespContent successRespContent(long txnId) {
        RespContent respContent = new RespContent();
        respContent.setTxnId(txnId);
        respContent.setStatus(LoadStatus.SUCCESS);
        return respContent;
    }

    private RespContent failedRespContent(String message, String errorUrl) {
        RespContent respContent = new RespContent();
        respContent.setStatus(LoadStatus.FAIL);
        respContent.setMessage(message);
        respContent.setErrorURL(errorUrl);
        return respContent;
    }

    private List<String> captureTimestampTzZoneWarnings(RunnableWithException action)
            throws Exception {
        List<String> warnings = Collections.synchronizedList(new ArrayList<>());
        AbstractAppender appender =
                new AbstractAppender(
                        "timestamp-tz-zone-warning", null, null, true, Property.EMPTY_ARRAY) {
                    @Override
                    public void append(LogEvent event) {
                        String message = event.getMessage().getFormattedMessage();
                        if (event.getLevel() == Level.WARN
                                && message.contains("'sink.datetime-timezone' is not set")) {
                            warnings.add(message);
                        }
                    }
                };
        appender.start();
        Logger logger = (Logger) LogManager.getLogger(DorisSinkWriter.class);
        Level originalLevel = logger.getLevel();
        logger.addAppender(appender);
        logger.setLevel(Level.WARN);
        try {
            action.run();
        } finally {
            logger.removeAppender(appender);
            logger.setLevel(originalLevel);
            appender.stop();
        }
        return new ArrayList<>(warnings);
    }

    private PhysicalColumn timestampTzColumn(String name) {
        return PhysicalColumn.of(
                name, LocalTimeType.OFFSET_DATE_TIME_TYPE, (Long) null, true, null, null);
    }

    private AlterTableAddColumnEvent addTimestampTzColumnEvent(String name) {
        return AlterTableAddColumnEvent.add(
                TableIdentifier.of("doris", "test_db", null, "test_table"),
                timestampTzColumn(name));
    }

    private RecordingStreamLoadFactory frontendOnlyFactory() throws Exception {
        DorisStreamLoad frontendLoad = mock(DorisStreamLoad.class);
        when(frontendLoad.stopLoad()).thenReturn(successRespContent(41L));
        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", frontendLoad);
        return factory;
    }

    private CatalogTable mockCatalogTable(PhysicalColumn extraColumn) {
        TableSchema tableSchema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "id", BasicType.LONG_TYPE, (Long) null, true, null, null))
                        .column(extraColumn)
                        .build();
        CatalogTable catalogTable = mock(CatalogTable.class);
        when(catalogTable.getTablePath()).thenReturn(TablePath.of("test_db", "test_table"));
        when(catalogTable.getTableSchema()).thenReturn(tableSchema);
        when(catalogTable.getSeaTunnelRowType()).thenReturn(tableSchema.toPhysicalRowDataType());
        return catalogTable;
    }

    private String labelPrefixForTest(String configuredPrefix, boolean enable2PC) throws Exception {
        DorisStreamLoad streamLoad = mock(DorisStreamLoad.class);
        RecordingStreamLoadFactory factory = new RecordingStreamLoadFactory();
        factory.register("fe1:8030", streamLoad);
        CatalogTable table = mockCatalogTable();
        when(table.getTablePath()).thenReturn(TablePath.of("db", "t"));
        DorisSinkConfig config = createSinkConfig(false, enable2PC);
        config.setLabelPrefix(configuredPrefix);
        DorisSinkWriter writer =
                new DorisSinkWriter(
                        new DefaultSinkWriterContext(0, 1),
                        new ArrayList<>(),
                        table,
                        config,
                        "1",
                        "source_a",
                        factory);
        try {
            return writer.snapshotState(0).get(0).getLabelPrefix();
        } finally {
            writer.close();
        }
    }

    /**
     * Supplies deterministic native handles or construction failures without opening HTTP clients.
     * Recorded host selection keeps routed and direct-to-BE initialization assertions observable.
     */
    private static final class RecordingStreamLoadFactory implements DorisStreamLoadFactory {
        private final Map<String, DorisStreamLoad> streamLoads = new HashMap<>();
        private final Map<String, RuntimeException> createFailures = new HashMap<>();
        private final List<String> createdHosts = new ArrayList<>();

        @Override
        public DorisStreamLoad create(
                String hostPort,
                TablePath tablePath,
                DorisSinkConfig dorisSinkConfig,
                LabelGenerator labelGenerator) {
            createdHosts.add(hostPort);
            RuntimeException createFailure = createFailures.get(hostPort);
            if (createFailure != null) {
                throw createFailure;
            }
            DorisStreamLoad streamLoad = streamLoads.get(hostPort);
            if (streamLoad == null) {
                throw new IllegalArgumentException("Unexpected host " + hostPort);
            }
            return streamLoad;
        }

        private void register(String host, DorisStreamLoad streamLoad) {
            streamLoads.put(host, streamLoad);
        }

        private void registerFailure(String host, RuntimeException exception) {
            createFailures.put(host, exception);
        }

        private List<String> getCreatedHosts() {
            return createdHosts;
        }
    }
}
