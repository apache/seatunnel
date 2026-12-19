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

package org.apache.seatunnel.transform.llm;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.factory.TableTransformFactoryContext;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.SeaTunnelFlatMapTransform;
import org.apache.seatunnel.api.transform.SeaTunnelMapTransform;
import org.apache.seatunnel.api.transform.SeaTunnelTransform;
import org.apache.seatunnel.transform.nlpmodel.ModelInvocationErrorType;
import org.apache.seatunnel.transform.nlpmodel.ModelInvocationException;
import org.apache.seatunnel.transform.nlpmodel.llm.LLMTransform;
import org.apache.seatunnel.transform.nlpmodel.llm.LLMTransformConfig;
import org.apache.seatunnel.transform.nlpmodel.llm.LLMTransformFactory;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import okhttp3.mockwebserver.SocketPolicy;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** {@code process_batch_size} rows go to the model in one request; see {@link LLMTransform}. */
class LLMBatchInferenceTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private MockWebServer server;
    private SeaTunnelTransform<SeaTunnelRow> transform;

    @BeforeEach
    void setUp() throws IOException {
        server = new MockWebServer();
        server.start();
    }

    @AfterEach
    void tearDown() throws IOException {
        try {
            if (transform != null) {
                transform.close();
            }
        } finally {
            server.shutdown();
        }
    }

    @Test
    void retainsTheReleasedJavaOptionField() {
        Assertions.assertEquals(
                "inference_batch_size", LLMTransformConfig.INFERENCE_BATCH_SIZE.key());
        Assertions.assertEquals(100, LLMTransformConfig.INFERENCE_BATCH_SIZE.defaultValue());
    }

    @Test
    void sendsOneRequestPerFullBatchAndKeepsRowOrder() throws Exception {
        LLMTransform llm = transform(options("STRING", 3));
        enqueue("[\"a\", \"b\", \"c\"]");

        Assertions.assertTrue(llm.flatMap(row("one")).isEmpty());
        Assertions.assertTrue(llm.flatMap(row("two")).isEmpty());
        List<SeaTunnelRow> outputs = llm.flatMap(row("three"));

        Assertions.assertEquals(Arrays.asList("a", "b", "c"), outputValues(outputs));
        Assertions.assertEquals(Arrays.asList("one", "two", "three"), inputValues(outputs));
        Assertions.assertEquals(1, server.getRequestCount());
        Assertions.assertEquals(
                Arrays.asList("one", "two", "three"), requestedRows(server.takeRequest()));
        SeaTunnelRow output = outputs.get(1);
        Assertions.assertEquals("test.input", output.getTableId());
        Assertions.assertEquals(RowKind.UPDATE_AFTER, output.getRowKind());
    }

    @Test
    void flushSendsThePartialBatch() throws Exception {
        LLMTransform llm = transform(options("STRING", 3));
        Assertions.assertTrue(llm.flush().isEmpty());

        Assertions.assertTrue(llm.flatMap(row("one")).isEmpty());
        Assertions.assertTrue(llm.flatMap(row("two")).isEmpty());
        enqueue("[\"a\", \"b\"]");
        List<SeaTunnelRow> outputs = llm.flush();

        Assertions.assertEquals(Arrays.asList("a", "b"), outputValues(outputs));
        Assertions.assertEquals(1, server.getRequestCount());
        Assertions.assertEquals(Arrays.asList("one", "two"), requestedRows(server.takeRequest()));
        Assertions.assertTrue(llm.flush().isEmpty());
        Assertions.assertEquals(1, server.getRequestCount());
    }

    @Test
    void wrongNumberOfAnswersFallsBackToOneRequestPerRow() throws Exception {
        LLMTransform llm = transform(options("STRING", 2));
        enqueue("[\"only-one\"]");
        enqueue("[\"a\"]");
        enqueue("[\"b\"]");

        Assertions.assertTrue(llm.flatMap(row("one")).isEmpty());
        List<SeaTunnelRow> outputs = llm.flatMap(row("two"));

        Assertions.assertEquals(Arrays.asList("a", "b"), outputValues(outputs));
        Assertions.assertEquals(Arrays.asList("one", "two"), inputValues(outputs));
        Assertions.assertEquals(3, server.getRequestCount());
        Assertions.assertEquals(Arrays.asList("one", "two"), requestedRows(server.takeRequest()));
        Assertions.assertEquals(
                Collections.singletonList("one"), requestedRows(server.takeRequest()));
        Assertions.assertEquals(
                Collections.singletonList("two"), requestedRows(server.takeRequest()));
    }

    @ParameterizedTest
    @ValueSource(ints = {401, 403, 429, 500})
    void failedBatchRequestDoesNotFanOut(int status) throws Exception {
        LLMTransform llm = transform(options("STRING", 2));
        server.enqueue(new MockResponse().setResponseCode(status).setBody("private-response"));
        enqueue("[\"a\"]");
        enqueue("[\"b\"]");

        llm.flatMap(row("one"));
        RuntimeException failure =
                Assertions.assertThrows(RuntimeException.class, () -> llm.flatMap(row("two")));
        Assertions.assertTrue(failure.getCause().getMessage().contains(Integer.toString(status)));
        Assertions.assertFalse(failure.getCause().getMessage().contains("private-response"));
        Assertions.assertEquals(1, server.getRequestCount());
    }

    @Test
    void truncatedFlushResponseDoesNotReplayPendingRows() throws Exception {
        LLMTransform llm = transform(options("STRING", 3));
        server.enqueue(
                new MockResponse()
                        .setBody("private-response")
                        .setSocketPolicy(SocketPolicy.DISCONNECT_DURING_RESPONSE_BODY));
        enqueue("[\"a\"]");
        enqueue("[\"b\"]");

        llm.flatMap(row("one"));
        llm.flatMap(row("two"));
        RuntimeException failure = Assertions.assertThrows(RuntimeException.class, llm::flush);
        ModelInvocationException cause =
                Assertions.assertInstanceOf(ModelInvocationException.class, failure.getCause());
        Assertions.assertEquals(
                ModelInvocationErrorType.UNKNOWN_REMOTE_ERROR, cause.getErrorType());
        Assertions.assertFalse(cause.getMessage().contains("private"));
        Assertions.assertEquals(1, server.getRequestCount());
    }

    @Test
    void rowThatStillFailsAfterTheFallbackFailsTheTransform() throws Exception {
        LLMTransform llm = transform(options("STRING", 2));
        enqueue("[\"only-one\"]");
        server.enqueue(new MockResponse().setResponseCode(500));

        llm.flatMap(row("one"));
        Assertions.assertThrows(RuntimeException.class, () -> llm.flatMap(row("two")));
    }

    @Test
    void batchSizeOneSendsOneRequestPerRowFromFlatMap() throws Exception {
        LLMTransform llm = transform(options("STRING", 1));
        enqueue("[\"a\"]");
        enqueue("[\"b\"]");

        Assertions.assertEquals(
                Collections.singletonList("a"), outputValues(llm.flatMap(row("one"))));
        Assertions.assertEquals(
                Collections.singletonList("b"), outputValues(llm.flatMap(row("two"))));
        Assertions.assertTrue(llm.flush().isEmpty());
        Assertions.assertEquals(2, server.getRequestCount());
    }

    @Test
    void defaultIsOneRowPerRequest() throws Exception {
        LLMTransform llm = transform(options("STRING", null));
        enqueue("[\"a\"]");
        Assertions.assertEquals(
                Collections.singletonList("a"), outputValues(llm.flatMap(row("one"))));
        Assertions.assertEquals(1, server.getRequestCount());
    }

    @Test
    void legacyAliasInferenceBatchSizeIsHonoured() throws Exception {
        Map<String, Object> options = options("STRING", null);
        options.put("inference_batch_size", 2);
        LLMTransform llm = transform(options);
        enqueue("[\"a\", \"b\"]");

        Assertions.assertTrue(llm.flatMap(row("one")).isEmpty());
        Assertions.assertEquals(Arrays.asList("a", "b"), outputValues(llm.flatMap(row("two"))));
        Assertions.assertEquals(1, server.getRequestCount());
    }

    @Test
    void rejectsBatchSizeBelowOne() {
        IllegalArgumentException error =
                Assertions.assertThrows(
                        IllegalArgumentException.class, () -> transform(options("STRING", 0)));
        Assertions.assertTrue(
                error.getMessage().contains("process_batch_size"), error.getMessage());
    }

    @Test
    void strictBooleanValidationAppliesToEveryRowOfABatch() throws Exception {
        Map<String, Object> options = options("BOOLEAN", 2);
        options.put("strict_boolean_output", true);
        LLMTransform llm = transform(options);
        enqueue("[true, false]");

        llm.flatMap(row("one"));
        Assertions.assertEquals(Arrays.asList(true, false), outputValues(llm.flatMap(row("two"))));

        enqueue("[true, \"unknown\"]");
        llm.flatMap(row("three"));
        Assertions.assertThrows(RuntimeException.class, () -> llm.flatMap(row("four")));
    }

    @Test
    @SuppressWarnings("unchecked")
    void factoryWrapperHoldsRowsAndFlushesThem() throws Exception {
        TableTransformFactoryContext context = context(options("STRING", 2));
        transform = new LLMTransformFactory().createTransform(context).createTransform();
        Assertions.assertTrue(transform instanceof SeaTunnelFlatMapTransform);
        SeaTunnelFlatMapTransform<SeaTunnelRow> wrapper =
                (SeaTunnelFlatMapTransform<SeaTunnelRow>) transform;
        wrapper.open();

        Assertions.assertTrue(wrapper.flatMap(row("one")).isEmpty());
        enqueue("[\"a\"]");
        Assertions.assertEquals(Collections.singletonList("a"), outputValues(wrapper.flush()));
        Assertions.assertEquals(1, server.getRequestCount());
    }

    @Test
    @SuppressWarnings("unchecked")
    void factoryEnablesBatchingForAPerTableRule() throws Exception {
        Map<String, Object> config = options("STRING", null);
        Map<String, Object> rule = options("STRING", 2);
        rule.put("table_path", "test.input");
        config.put("table_transform", Collections.singletonList(rule));

        transform = new LLMTransformFactory().createTransform(context(config)).createTransform();
        SeaTunnelFlatMapTransform<SeaTunnelRow> wrapper =
                Assertions.assertInstanceOf(SeaTunnelFlatMapTransform.class, transform);
        wrapper.open();
        Assertions.assertTrue(wrapper.flatMap(row("one")).isEmpty());
        enqueue("[\"a\"]");
        Assertions.assertEquals(Collections.singletonList("a"), outputValues(wrapper.flush()));
    }

    @Test
    void mapContractStillWorksRowByRow() throws Exception {
        LLMTransform llm = transform(options("STRING", 3));
        enqueue("[\"a\"]");
        SeaTunnelRow output = ((SeaTunnelMapTransform<SeaTunnelRow>) llm).map(row("one"));
        Assertions.assertEquals("a", output.getField(1));
        Assertions.assertTrue(llm.flush().isEmpty());
    }

    private LLMTransform transform(Map<String, Object> options) {
        TableTransformFactoryContext context = context(options);
        LLMTransform llm =
                new LLMTransform(context.getOptions(), context.getCatalogTables().get(0));
        llm.getProducedCatalogTable();
        llm.open();
        transform = llm;
        return llm;
    }

    private Map<String, Object> options(String outputType, Integer batchSize) {
        Map<String, Object> options = new HashMap<>();
        options.put("model_provider", "OPENAI");
        options.put("model", "test-model");
        options.put("api_key", "test-key");
        options.put("api_path", server.url("/chat/completions").toString());
        options.put("prompt", "Classify the input");
        options.put("output_data_type", outputType);
        if (batchSize != null) {
            options.put("process_batch_size", batchSize);
        }
        return options;
    }

    private TableTransformFactoryContext context(Map<String, Object> options) {
        ReadonlyConfig config = ReadonlyConfig.fromMap(options);
        ConfigValidator.of(config).validate(new LLMTransformFactory().optionRule());
        CatalogTable table =
                CatalogTable.of(
                        TableIdentifier.of("catalog", TablePath.of("test", "input")),
                        TableSchema.builder()
                                .column(
                                        PhysicalColumn.of(
                                                "text",
                                                BasicType.STRING_TYPE,
                                                (Long) null,
                                                true,
                                                null,
                                                null))
                                .build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "test input");
        return new TableTransformFactoryContext(
                Collections.singletonList(table),
                config,
                Thread.currentThread().getContextClassLoader());
    }

    private void enqueue(String content) throws IOException {
        ObjectNode response = MAPPER.createObjectNode();
        response.putArray("choices").addObject().putObject("message").put("content", content);
        server.enqueue(new MockResponse().setBody(MAPPER.writeValueAsString(response)));
    }

    private static SeaTunnelRow row(String text) {
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {text});
        row.setTableId("test.input");
        row.setRowKind(RowKind.UPDATE_AFTER);
        return row;
    }

    private static List<Object> outputValues(List<SeaTunnelRow> rows) {
        List<Object> values = new ArrayList<>(rows.size());
        for (SeaTunnelRow row : rows) {
            values.add(row.getField(1));
        }
        return values;
    }

    private static List<Object> inputValues(List<SeaTunnelRow> rows) {
        List<Object> values = new ArrayList<>(rows.size());
        for (SeaTunnelRow row : rows) {
            values.add(row.getField(0));
        }
        return values;
    }

    /** The {@code text} field of every row in the user message of the recorded request. */
    private static List<String> requestedRows(RecordedRequest request) throws IOException {
        JsonNode body = MAPPER.readTree(request.getBody().readUtf8());
        JsonNode rows = MAPPER.readTree(body.get("messages").get(1).get("content").asText());
        List<String> texts = new ArrayList<>();
        for (JsonNode row : rows) {
            texts.add(row.get("text").asText());
        }
        return texts;
    }
}
