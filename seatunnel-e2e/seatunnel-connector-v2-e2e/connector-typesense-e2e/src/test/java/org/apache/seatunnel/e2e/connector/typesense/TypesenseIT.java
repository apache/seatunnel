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

package org.apache.seatunnel.e2e.connector.typesense;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.google.common.collect.Lists;
import org.apache.seatunnel.shade.org.apache.commons.lang3.RandomUtils;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.Catalog;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.catalog.exception.TableAlreadyExistException;
import org.apache.seatunnel.api.table.catalog.exception.TableNotExistException;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.typesense.catalog.TypesenseCatalog;
import org.apache.seatunnel.connectors.seatunnel.typesense.client.TypesenseClient;
import org.apache.seatunnel.connectors.seatunnel.typesense.config.TypesenseBaseOptions;
import org.apache.seatunnel.connectors.seatunnel.typesense.config.TypesenseSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.typesense.exception.TypesenseBulkImportException;
import org.apache.seatunnel.connectors.seatunnel.typesense.exception.TypesenseConnectorException;
import org.apache.seatunnel.connectors.seatunnel.typesense.sink.TypesenseSinkWriter;
import org.apache.seatunnel.connectors.seatunnel.typesense.source.TypesenseSource;
import org.apache.seatunnel.connectors.seatunnel.typesense.source.TypesenseSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.typesense.source.TypesenseSourceState;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.TestContainer;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.mockito.ArgumentCaptor;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerLoggerFactory;
import org.typesense.api.FieldTypes;
import org.typesense.model.Field;
import org.typesense.model.SearchResultHit;

import com.sun.net.httpserver.HttpServer;
import lombok.extern.slf4j.Slf4j;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Slf4j
public class TypesenseIT extends TestSuiteBase implements TestResource {

    private static final String TYPESENSE_DOCKER_IMAGE = "typesense/typesense:26.0";

    private static final String HOST = "e2e_typesense";

    private static final int PORT = 8108;

    private GenericContainer<?> typesenseServer;

    private TypesenseClient typesenseClient;

    private static final String sinkCollection = "typesense_test_collection";

    private static final String sourceCollection = "typesense_test_collection_for_source";

    private Catalog catalog;

    @BeforeEach
    @Override
    public void startUp() throws Exception {
        typesenseServer =
                new GenericContainer<>(TYPESENSE_DOCKER_IMAGE)
                        .withNetwork(NETWORK)
                        .withNetworkAliases(HOST)
                        .withExposedPorts(PORT)
                        .withPrivilegedMode(true)
                        .withStartupAttempts(5)
                        .withCommand("--data-dir=/", "--api-key=xyz")
                        .withStartupTimeout(Duration.ofMinutes(5))
                        .withLogConsumer(
                                new Slf4jLogConsumer(
                                        DockerLoggerFactory.getLogger(TYPESENSE_DOCKER_IMAGE)));
        Startables.deepStart(Stream.of(typesenseServer)).join();
        log.info("Typesense container started");
        Awaitility.given()
                .ignoreExceptions()
                .atLeast(1L, TimeUnit.SECONDS)
                .pollInterval(1L, TimeUnit.SECONDS)
                .atMost(120L, TimeUnit.SECONDS)
                .untilAsserted(this::initConnection);
    }

    private Map<String, Object> connectionConfig() {
        Map<String, Object> config = new HashMap<>();
        config.put(
                TypesenseBaseOptions.HOSTS.key(),
                Lists.newArrayList(
                        typesenseServer.getHost() + ":" + typesenseServer.getMappedPort(PORT)));
        config.put(TypesenseBaseOptions.APIKEY.key(), "xyz");
        config.put(TypesenseBaseOptions.PROTOCOL.key(), "http");
        return config;
    }

    private void initConnection() {
        ReadonlyConfig readonlyConfig = ReadonlyConfig.fromMap(connectionConfig());

        typesenseClient = TypesenseClient.createInstance(readonlyConfig);
        catalog = new TypesenseCatalog("ty", "", readonlyConfig);
        catalog.open();
    }

    /** Test setting primary_keys parameter write Typesense */
    @TestTemplate
    public void testFakeToTypesenseWithPrimaryKeys(TestContainer container) throws Exception {
        Container.ExecResult execResult =
                container.executeJob("/fake_to_typesense_with_primary_keys.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Assertions.assertEquals(typesenseClient.search(sinkCollection, null, 0).getFound(), 5);
    }

    @Test
    public void testBufferedUpsertFlushesBeforeDelete() throws Exception {
        typesenseClient.createCollection(sinkCollection);
        typesenseClient.insert(
                sinkCollection, Lists.newArrayList("{\"id\":\"42\",\"name\":\"old\"}"));
        Assertions.assertEquals(typesenseClient.search(sinkCollection, null, 0).getFound(), 1);

        Map<String, Object> config = connectionConfig();
        config.put(TypesenseSinkOptions.COLLECTION.key(), sinkCollection);
        config.put(TypesenseSinkOptions.PRIMARY_KEYS.key(), Collections.singletonList("id"));
        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.builder()
                                        .name("id")
                                        .dataType(BasicType.STRING_TYPE)
                                        .nullable(false)
                                        .build())
                        .column(
                                PhysicalColumn.builder()
                                        .name("name")
                                        .dataType(BasicType.STRING_TYPE)
                                        .nullable(true)
                                        .build())
                        .build();
        CatalogTable table =
                CatalogTable.of(
                        TableIdentifier.of("typesense", "default", sinkCollection),
                        schema,
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "");
        TypesenseSinkWriter writer =
                new TypesenseSinkWriter(null, table, ReadonlyConfig.fromMap(config), 10, 1);
        SeaTunnelRow update = new SeaTunnelRow(new Object[] {"42", "updated"});
        update.setRowKind(RowKind.UPDATE_AFTER);
        SeaTunnelRow delete = new SeaTunnelRow(new Object[] {"42", "updated"});
        delete.setRowKind(RowKind.DELETE);

        writer.write(update);
        writer.write(delete);
        writer.prepareCommit();
        writer.close();

        Assertions.assertEquals(typesenseClient.search(sinkCollection, null, 0).getFound(), 0);
    }

    @TestTemplate
    public void testCompositeKeyEncodingAvoidsDocumentIdCollisions(TestContainer container)
            throws Exception {
        Container.ExecResult result =
                container.executeJob("/fake_to_typesense_composite_key_encoding.conf");
        Assertions.assertEquals(0, result.getExitCode());
        Assertions.assertEquals(2, typesenseClient.search(sinkCollection, null, 0).getFound());
    }

    @TestTemplate
    public void testFakeToTypesenseWithRecreateSchema(TestContainer container) throws Exception {
        List<Field> fields = new ArrayList<>();
        fields.add(new Field().name("T").type(FieldTypes.BOOL));
        Assertions.assertTrue(typesenseClient.createCollection(sinkCollection, fields));
        Map<String, String> field = typesenseClient.getField(sinkCollection);
        Container.ExecResult execResult =
                container.executeJob("/fake_to_typesense_with_recreate_schema.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Assertions.assertEquals(typesenseClient.search(sinkCollection, null, 0).getFound(), 5);
        Assertions.assertNotEquals(field, typesenseClient.getField(sinkCollection));
    }

    @TestTemplate
    public void testFakeToTypesenseWithErrorWhenNotExists(TestContainer container)
            throws Exception {
        Container.ExecResult execResult =
                container.executeJob("/fake_to_typesense_with_error_when_not_exists.conf");
        Assertions.assertEquals(1, execResult.getExitCode());
    }

    @TestTemplate
    public void testFakeToTypesenseWithCreateWhenNotExists(TestContainer container)
            throws Exception {
        Container.ExecResult execResult =
                container.executeJob("/fake_to_typesense_with_create_when_not_exists.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Assertions.assertEquals(typesenseClient.search(sinkCollection, null, 0).getFound(), 5);
    }

    @TestTemplate
    public void testFakeToTypesenseWithDropData(TestContainer container) throws Exception {
        String initData = "{\"name\":\"Han\",\"age\":12}";
        typesenseClient.createCollection(sinkCollection);
        typesenseClient.insert(sinkCollection, Lists.newArrayList(initData));
        Assertions.assertEquals(typesenseClient.search(sinkCollection, null, 0).getFound(), 1);
        Container.ExecResult execResult =
                container.executeJob("/fake_to_typesense_with_drop_data.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Assertions.assertEquals(typesenseClient.search(sinkCollection, null, 0).getFound(), 5);
    }

    @TestTemplate
    public void testFakeToTypesenseWithAppendData(TestContainer container) throws Exception {
        String initData = "{\"name\":\"Han\",\"age\":12}";
        typesenseClient.createCollection(sinkCollection);
        typesenseClient.insert(sinkCollection, Lists.newArrayList(initData));
        Assertions.assertEquals(typesenseClient.search(sinkCollection, null, 0).getFound(), 1);
        Container.ExecResult execResult =
                container.executeJob("/fake_to_typesense_with_append_data.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Assertions.assertEquals(typesenseClient.search(sinkCollection, null, 0).getFound(), 6);
    }

    @TestTemplate
    public void testFakeToTypesenseWithErrorWhenDataExists(TestContainer container)
            throws Exception {
        String initData = "{\"name\":\"Han\",\"age\":12}";
        typesenseClient.createCollection(sinkCollection);
        typesenseClient.insert(sinkCollection, Lists.newArrayList(initData));
        Assertions.assertEquals(typesenseClient.search(sinkCollection, null, 0).getFound(), 1);
        Container.ExecResult execResult =
                container.executeJob("/fake_to_typesense_with_error_when_data_exists.conf");
        Assertions.assertEquals(1, execResult.getExitCode());
    }

    @Test
    public void testBulkImportFailureIsPropagated() {
        String collection = "typesense_bulk_import_failure";
        typesenseClient.createCollection(
                collection,
                Collections.singletonList(new Field().name("value").type(FieldTypes.INT32)));
        try {
            TypesenseBulkImportException exception =
                    Assertions.assertThrows(
                            TypesenseBulkImportException.class,
                            () ->
                                    typesenseClient.insert(
                                            collection,
                                            Arrays.asList(
                                                    "{\"id\":\"valid\",\"value\":1}",
                                                    "{\"id\":\"invalid\",\"value\":\"invalid\"}")));

            Assertions.assertEquals(
                    Collections.singletonList(1), exception.getFailedDocumentIndexes());
            Assertions.assertTrue(exception.isRetryable());
            Assertions.assertTrue(exception.getMessage().contains(collection));
            Assertions.assertTrue(exception.getMessage().contains("document index 1 (code 400)"));
            Assertions.assertEquals(1, typesenseClient.collectionDocNum(collection));
        } finally {
            typesenseClient.dropCollection(collection);
        }
    }

    @Test
    public void testCloseDoesNotDuplicateAcceptedDocumentAfterRetryExhaustion() {
        String collection = "typesense_bulk_import_close";
        typesenseClient.createCollection(
                collection,
                Collections.singletonList(new Field().name("content").type(FieldTypes.STRING)));
        try {
            CatalogTable table =
                    CatalogTable.of(
                            TableIdentifier.of("ty", "default", collection),
                            CatalogTableUtil.buildSimpleTextTable());
            TypesenseSinkWriter writer =
                    new TypesenseSinkWriter(
                            null, table, ReadonlyConfig.fromMap(connectionConfig()), 2, 2);

            // Typesense assigns an ID on each import, so a replay would create a second document.
            writer.write(new SeaTunnelRow(new Object[] {"accepted"}));
            Assertions.assertThrows(
                    TypesenseConnectorException.class,
                    () -> writer.write(new SeaTunnelRow(new Object[] {null})));
            Assertions.assertEquals(1, typesenseClient.collectionDocNum(collection));
            Assertions.assertThrows(TypesenseConnectorException.class, writer::close);
            Assertions.assertEquals(1, typesenseClient.collectionDocNum(collection));
        } finally {
            typesenseClient.dropCollection(collection);
        }
    }

    @Test
    public void testCloseAfterIncompleteImportResponse() throws Exception {
        String collection = "typesense_incomplete_import_response";
        HttpServer proxy = HttpServer.create();
        typesenseClient.createCollection(
                collection,
                Collections.singletonList(new Field().name("content").type(FieldTypes.STRING)));
        try {
            proxy.bind(new InetSocketAddress("127.0.0.1", 0), 0);
            // Let Typesense assign IDs to both documents, then return only the first result.
            proxy.createContext(
                    "/",
                    exchange -> {
                        try (BufferedReader input =
                                new BufferedReader(
                                        new InputStreamReader(
                                                exchange.getRequestBody(),
                                                StandardCharsets.UTF_8))) {
                            typesenseClient.insert(
                                    collection, input.lines().collect(Collectors.toList()));
                        }
                        byte[] result = "{\"success\":true}\n".getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(200, result.length);
                        try (OutputStream output = exchange.getResponseBody()) {
                            output.write(result);
                        }
                    });
            proxy.start();
            Map<String, Object> config = connectionConfig();
            config.put(
                    TypesenseBaseOptions.HOSTS.key(),
                    Collections.singletonList("127.0.0.1:" + proxy.getAddress().getPort()));
            CatalogTable table =
                    CatalogTable.of(
                            TableIdentifier.of("ty", "default", collection),
                            CatalogTableUtil.buildSimpleTextTable());
            TypesenseSinkWriter writer =
                    new TypesenseSinkWriter(null, table, ReadonlyConfig.fromMap(config), 2, 2);

            writer.write(new SeaTunnelRow(new Object[] {"first"}));
            Assertions.assertThrows(
                    TypesenseConnectorException.class,
                    () -> writer.write(new SeaTunnelRow(new Object[] {"second"})));
            Assertions.assertEquals(2, typesenseClient.collectionDocNum(collection));
            writer.close();
            Assertions.assertEquals(2, typesenseClient.collectionDocNum(collection));
        } finally {
            proxy.stop(0);
            typesenseClient.dropCollection(collection);
        }
    }

    public List<String> genTestData(int recordNum) {
        ArrayList<String> testDataList = new ArrayList<>();
        ObjectMapper objectMapper = new ObjectMapper();
        HashMap<String, Object> doc = new HashMap<>();
        for (int i = 0; i < recordNum; i++) {
            try {
                doc.put("num_employees", RandomUtils.nextInt());
                doc.put("flag", RandomUtils.nextBoolean());
                doc.put("num", RandomUtils.nextLong());
                doc.put("company_name", "A" + RandomUtils.nextInt(1, 100));
                testDataList.add(objectMapper.writeValueAsString(doc));
            } catch (JsonProcessingException e) {
                throw new RuntimeException(e);
            }
        }
        return testDataList;
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testReadAfterFailedAssignmentAndCheckpointRestore() throws Exception {
        typesenseClient.createCollection(sourceCollection);
        typesenseClient.insert(
                sourceCollection,
                Arrays.asList("{\"id\":\"a\",\"num\":1}", "{\"id\":\"b\",\"num\":2}"));

        Map<String, Object> config = connectionConfig();
        config.put(TypesenseBaseOptions.COLLECTION.key(), sourceCollection);
        config.put("query", "q=*&sort_by=num:asc");
        config.put(
                "schema",
                Collections.singletonMap("fields", Collections.singletonMap("id", "string")));
        TypesenseSource source = new TypesenseSource(ReadonlyConfig.fromMap(config));
        SourceSplitEnumerator.Context<TypesenseSourceSplit> context =
                mock(SourceSplitEnumerator.Context.class);
        when(context.currentParallelism()).thenReturn(1);
        when(context.registeredReaders()).thenReturn(Collections.singleton(0));
        IllegalStateException failure = new IllegalStateException("Assignment failed");
        doThrow(failure).doNothing().when(context).assignSplit(eq(0), anyList());

        TypesenseSourceState checkpoint;
        try (SourceSplitEnumerator<TypesenseSourceSplit, TypesenseSourceState> enumerator =
                source.createEnumerator(context)) {
            enumerator.open();
            enumerator.registerReader(0);
            Assertions.assertSame(
                    failure, Assertions.assertThrows(IllegalStateException.class, enumerator::run));
            verify(context, never()).signalNoMoreSplits(0);
            checkpoint = enumerator.snapshotState(1L);
            // A later successful assignment must not change the checkpoint being serialized.
            enumerator.run();
        }

        Serializer<TypesenseSourceState> serializer = source.getEnumeratorStateSerializer();
        TypesenseSourceState restoredState =
                serializer.deserialize(serializer.serialize(checkpoint));
        assertRestoredRows(source, restoredState, false, Arrays.asList("a", "b"));
        assertRestoredRows(source, restoredState, true, Collections.singletonList("b"));
    }

    @SuppressWarnings("unchecked")
    private void assertRestoredRows(
            TypesenseSource source,
            TypesenseSourceState restoredState,
            boolean returnReaderSplit,
            List<String> expectedIds)
            throws Exception {
        SourceSplitEnumerator.Context<TypesenseSourceSplit> restoredContext =
                mock(SourceSplitEnumerator.Context.class);
        when(restoredContext.currentParallelism()).thenReturn(1);
        when(restoredContext.registeredReaders()).thenReturn(Collections.singleton(0));
        SourceReader.Context readerContext = mock(SourceReader.Context.class);
        try (SourceReader<SeaTunnelRow, TypesenseSourceSplit> reader =
                        source.createReader(readerContext);
                SourceSplitEnumerator<TypesenseSourceSplit, TypesenseSourceState> restored =
                        source.restoreEnumerator(restoredContext, restoredState)) {
            reader.open();
            restored.open();
            if (returnReaderSplit) {
                TypesenseSourceSplit pending = restoredState.getPendingSplit().get(0).get(0);
                TypesenseSourceSplit returned =
                        source.getSplitSerializer()
                                .deserialize(source.getSplitSerializer().serialize(pending));
                returned.getSourceCollectionInfo().setOffset(1);
                restored.addSplitsBack(Collections.singletonList(returned), 1);
            }
            restored.registerReader(0);
            restored.run();
            ArgumentCaptor<List<TypesenseSourceSplit>> splits = ArgumentCaptor.forClass(List.class);
            verify(restoredContext).assignSplit(eq(0), splits.capture());
            verify(restoredContext).signalNoMoreSplits(0);
            reader.addSplits(splits.getValue());
            reader.handleNoMoreSplits();

            Collector<SeaTunnelRow> output = mock(Collector.class);
            when(output.getCheckpointLock()).thenReturn(new Object());
            reader.pollNext(output);
            reader.pollNext(output);
            verify(readerContext).signalNoMoreElement();
            ArgumentCaptor<SeaTunnelRow> rows = ArgumentCaptor.forClass(SeaTunnelRow.class);
            verify(output, times(expectedIds.size())).collect(rows.capture());
            Assertions.assertEquals(
                    expectedIds,
                    rows.getAllValues().stream()
                            .map(row -> row.getField(0).toString())
                            .sorted()
                            .collect(Collectors.toList()));
        }
    }

    @TestTemplate
    public void testTypesenseSourceAndSink(TestContainer container) throws Exception {
        int recordNum = 100;
        List<String> testData = genTestData(recordNum);
        typesenseClient.createCollection(sourceCollection);
        typesenseClient.insert(sourceCollection, testData);
        Assertions.assertEquals(
                typesenseClient.search(sourceCollection, null, 0).getFound(), recordNum);
        Container.ExecResult execResult = container.executeJob("/typesense_source_and_sink.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Assertions.assertEquals(
                typesenseClient.search(sinkCollection, null, 0).getFound(), recordNum);
    }

    @TestTemplate
    public void testTypesenseToTypesense(TestContainer container) throws Exception {
        String typesenseToTypesenseSource = "typesense_to_typesense_source";
        String typesenseToTypesenseSink = "typesense_to_typesense_sink";
        List<String> testData = new ArrayList<>();
        // The two documents deliberately mix the value shapes the deserializer optimizes: a JSON
        // integer for a LONG column, a JSON boolean, a JSON double that still needs the decimal
        // conversion for a FLOAT column, and a string field the second document omits.
        testData.add(
                "{\"c_row\":{\"c_array_int\":[12,45,96,8],\"c_int\":91,\"c_string\":\"String_412\"},\"company_name\":\"Company_9986\",\"company_name_list\":[\"Company_9986_Alias_1\",\"Company_9986_Alias_2\"],\"country\":\"Country_181\",\"flag\":true,\"id\":\"9986\",\"note\":\"kept\",\"num_employees\":1914,\"score\":12.5}");
        testData.add(
                "{\"c_row\":{\"c_array_int\":[60],\"c_int\":9,\"c_string\":\"String_371\"},\"company_name\":\"Company_9988\",\"company_name_list\":[\"Company_9988_Alias_1\",\"Company_9988_Alias_2\",\"Company_9988_Alias_3\"],\"country\":\"Country_86\",\"flag\":false,\"id\":\"9988\",\"num_employees\":7366,\"score\":7.25}");
        typesenseClient.createCollection(typesenseToTypesenseSource);
        typesenseClient.insert(typesenseToTypesenseSource, testData);
        Assertions.assertEquals(
                typesenseClient.search(typesenseToTypesenseSource, null, 0).getFound(), 2);
        Container.ExecResult execResult = container.executeJob("/typesense_to_typesense.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Assertions.assertEquals(
                typesenseClient.search(typesenseToTypesenseSink, null, 0).getFound(), 2);

        // Assert the named values of a real transport response, so the optimized conversions are
        // proven on the path the connector actually reads instead of only in the unit test.
        Map<String, Object> firstSinkDocument = findSinkDocument(typesenseToTypesenseSink, 1914L);
        Assertions.assertEquals(
                1914L,
                ((Number) firstSinkDocument.get("num_employees")).longValue(),
                "a JSON integer must reach the LONG column unchanged");
        Assertions.assertEquals(
                Boolean.TRUE,
                firstSinkDocument.get("flag"),
                "a JSON boolean must reach the BOOLEAN column unchanged");
        Assertions.assertEquals(
                12.5f,
                ((Number) firstSinkDocument.get("score")).floatValue(),
                "a JSON double must reach the FLOAT column through the decimal conversion");
        Assertions.assertEquals(
                "kept", firstSinkDocument.get("note"), "a present string must reach the sink");

        Map<String, Object> secondSinkDocument = findSinkDocument(typesenseToTypesenseSink, 7366L);
        Assertions.assertEquals(
                Boolean.FALSE,
                secondSinkDocument.get("flag"),
                "a JSON false must not be turned into the null sentinel");
        Assertions.assertEquals(
                7.25f,
                ((Number) secondSinkDocument.get("score")).floatValue(),
                "a JSON double must reach the FLOAT column through the decimal conversion");
        Assertions.assertFalse(
                secondSinkDocument.containsKey("note"),
                "a field the source document omits must stay omitted in the sink document");

        ObjectMapper objectMapper = new ObjectMapper();
        Map<String, Object> sourceData = objectMapper.readValue(testData.get(0), Map.class);
        Map<String, Object> sinkData = new HashMap<>(firstSinkDocument);
        Assertions.assertNotEquals(sourceData.remove("id"), sinkData.remove("id"));
        Assertions.assertEquals(sourceData, sinkData);
    }

    /** Returns the sink document whose {@code num_employees} identifies the source document. */
    private Map<String, Object> findSinkDocument(String collection, long numEmployees)
            throws Exception {
        for (SearchResultHit hit : typesenseClient.search(collection, null, 0).getHits()) {
            Map<String, Object> document = hit.getDocument();
            Object employees = document.get("num_employees");
            if (employees instanceof Number && ((Number) employees).longValue() == numEmployees) {
                return document;
            }
        }
        throw new AssertionError(
                "No sink document with num_employees = " + numEmployees + " in " + collection);
    }

    @TestTemplate
    public void testTypesenseToTypesenseWithQuery(TestContainer container) throws Exception {
        String typesenseToTypesenseSource = "typesense_to_typesense_source_with_query";
        String typesenseToTypesenseSink = "typesense_to_typesense_sink_with_query";
        List<String> testData = new ArrayList<>();
        // The two documents deliberately mix the value shapes the deserializer optimizes: a JSON
        // integer for a LONG column, a JSON boolean, a JSON double that still needs the decimal
        // conversion for a FLOAT column, and a string field the second document omits.
        testData.add(
                "{\"c_row\":{\"c_array_int\":[12,45,96,8],\"c_int\":91,\"c_string\":\"String_412\"},\"company_name\":\"Company_9986\",\"company_name_list\":[\"Company_9986_Alias_1\",\"Company_9986_Alias_2\"],\"country\":\"Country_181\",\"flag\":true,\"id\":\"9986\",\"note\":\"kept\",\"num_employees\":1914,\"score\":12.5}");
        testData.add(
                "{\"c_row\":{\"c_array_int\":[60],\"c_int\":9,\"c_string\":\"String_371\"},\"company_name\":\"Company_9988\",\"company_name_list\":[\"Company_9988_Alias_1\",\"Company_9988_Alias_2\",\"Company_9988_Alias_3\"],\"country\":\"Country_86\",\"flag\":false,\"id\":\"9988\",\"num_employees\":7366,\"score\":7.25}");
        testData.add(
                "{\"c_row\":{\"c_array_int\":[18,97],\"c_int\":32,\"c_string\":\"String_48\"},\"company_name\":\"Company_9880\",\"company_name_list\":[\"Company_9880_Alias_1\",\"Company_9880_Alias_2\",\"Company_9880_Alias_3\",\"Company_9880_Alias_4\"],\"country\":\"Country_159\",\"id\":\"9880\",\"num_employees\":141}");
        typesenseClient.createCollection(typesenseToTypesenseSource);
        typesenseClient.insert(typesenseToTypesenseSource, testData);
        Assertions.assertEquals(
                typesenseClient.search(typesenseToTypesenseSource, null, 0).getFound(), 3);
        Container.ExecResult execResult =
                container.executeJob("/typesense_to_typesense_with_query.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Assertions.assertEquals(
                typesenseClient.search(typesenseToTypesenseSink, null, 0).getFound(), 2);
    }

    @TestTemplate
    public void testCatalog(TestContainer container) {
        // Create table x 2
        TablePath tablePath = TablePath.of("tmp.tmp_table");
        TableIdentifier tableIdentifier = TableIdentifier.of("tmp_table", "tmp", "tmp_table");
        CatalogTable catalogTable =
                CatalogTable.of(
                        tableIdentifier,
                        CatalogTable.of(
                                tableIdentifier,
                                TableSchema.builder()
                                        .column(
                                                new PhysicalColumn(
                                                        "id",
                                                        BasicType.LONG_TYPE,
                                                        null,
                                                        null,
                                                        false,
                                                        null,
                                                        ""))
                                        .build(),
                                new HashMap<>(),
                                new ArrayList<>(),
                                ""));
        Assertions.assertDoesNotThrow(() -> catalog.createTable(tablePath, catalogTable, false));
        Assertions.assertThrows(
                TableAlreadyExistException.class,
                () -> catalog.createTable(tablePath, catalogTable, false));
        Assertions.assertDoesNotThrow(() -> catalog.createTable(tablePath, catalogTable, true));

        // delete table
        Assertions.assertDoesNotThrow(() -> catalog.dropTable(tablePath, false));
        Assertions.assertThrows(
                TableNotExistException.class, () -> catalog.dropTable(tablePath, false));
        Assertions.assertDoesNotThrow(() -> catalog.dropTable(tablePath, true));
    }

    @AfterEach
    @Override
    public void tearDown() {
        typesenseServer.close();
        if (catalog != null) {
            catalog.close();
        }
    }
}
