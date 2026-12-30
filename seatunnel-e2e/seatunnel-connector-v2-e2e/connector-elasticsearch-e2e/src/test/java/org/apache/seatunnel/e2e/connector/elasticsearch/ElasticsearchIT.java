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

package org.apache.seatunnel.e2e.connector.elasticsearch;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.seatunnel.shade.com.google.common.collect.Lists;
import org.apache.seatunnel.shade.com.google.common.collect.Maps;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.exception.DatabaseAlreadyExistException;
import org.apache.seatunnel.api.table.catalog.exception.DatabaseNotExistException;
import org.apache.seatunnel.api.table.converter.BasicTypeDefine;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.catalog.ElasticSearchCatalog;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.client.EsRestClient;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.client.EsType;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.dto.BulkResponse;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.dto.source.ScrollResult;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.container.TestContainerId;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.util.ContainerUtil;

import org.apache.commons.io.IOUtils;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.elasticsearch.ElasticsearchContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.DockerLoggerFactory;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
public class ElasticsearchIT extends TestSuiteBase implements TestResource {

    private static final long INDEX_REFRESH_TIMEOUT_SECONDS = 60L;

    private List<String> testDataset1;

    private List<String> testDataset2;

    private ElasticsearchContainer container;

    private EsRestClient esRestClient;

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @BeforeEach
    @Override
    public void startUp() throws Exception {
        container =
                new ElasticsearchContainer(
                                DockerImageName.parse("elasticsearch:8.9.0")
                                        .asCompatibleSubstituteFor(
                                                "docker.elastic.co/elasticsearch/elasticsearch"))
                        .withNetwork(NETWORK)
                        .withEnv("cluster.routing.allocation.disk.threshold_enabled", "false")
                        .withNetworkAliases("elasticsearch")
                        .withPassword("elasticsearch")
                        .withStartupAttempts(5)
                        .withStartupTimeout(Duration.ofMinutes(5))
                        .withLogConsumer(
                                new Slf4jLogConsumer(
                                        DockerLoggerFactory.getLogger("elasticsearch:8.9.0")));
        Startables.deepStart(Stream.of(container)).join();
        log.info("Elasticsearch container started");
        // Create configuration for EsRestClient
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("hosts", Lists.newArrayList("https://" + container.getHttpHostAddress()));
        configMap.put("username", "elastic");
        configMap.put("password", "elasticsearch");
        configMap.put("tls_verify_certificate", false);
        configMap.put("tls_verify_hostname", false);

        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        esRestClient = EsRestClient.createInstance(config);
        testDataset1 = generateTestDataSet1();
        testDataset2 = generateTestDataSet2();
        createIndexForResourceNull("st_index");
        createIndexDocs();
        createIndexWithFullType();
        createIndexForResourceNull("st_index4");
        createIndexWithNestType();
        createIndexForSqlSearch();
        generateTestSqlDataSet();
        createTestIndexWithData();
    }

    /** create a index,and bulk some documents */
    private void createIndexDocs() {
        createIndexDocsByName("st_index");
    }

    private void createIndexDocsByName(String indexName) {
        createIndexDocsByName(indexName, testDataset1);
    }

    private void createIndexForSqlSearch() throws IOException {
        String mapping =
                IOUtils.toString(
                        ContainerUtil.getResourcesFile("/elasticsearch/st_index_with_sql.json")
                                .toURI(),
                        StandardCharsets.UTF_8);
        esRestClient.createIndex("st_index_sql", mapping);
    }

    private void createTestIndexWithData() throws IOException {
        String indexName = "st_index_runtime";

        // Create index with explicit mapping for timestamp field
        String mapping =
                "{"
                        + "  \"mappings\": {"
                        + "    \"properties\": {"
                        + "      \"c_string\": { \"type\": \"keyword\" },"
                        + "      \"c_int\": { \"type\": \"integer\" },"
                        + "      \"c_timestamp\": { \"type\": \"date\" }"
                        + "    }"
                        + "  }"
                        + "}";
        esRestClient.createIndex(indexName, mapping);
        log.info("Created index with mapping: {}", indexName);

        // Prepare test data
        List<String> testData = generateRuntimeTestData();

        // Bulk insert data
        StringBuilder bulkRequestBody = new StringBuilder();
        for (String doc : testData) {
            bulkRequestBody
                    .append("{\"index\":{\"_index\":\"")
                    .append(indexName)
                    .append("\"}}\n")
                    .append(doc)
                    .append("\n");
        }

        BulkResponse response = esRestClient.bulk(bulkRequestBody.toString());
        Assertions.assertFalse(response.isErrors(), "Bulk insert should not have errors");
        log.info("Inserted {} documents into index: {}", testData.size(), indexName);

        // Poll until the bulk insert is visible, instead of a fixed sleep that
        // fails when index refresh is slower than expected under CI load.
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .until(
                        () ->
                                esRestClient.getIndexDocsCount(indexName).get(0).getDocsCount()
                                        == testData.size());
    }

    private void generateTestSqlDataSet() throws JsonProcessingException {
        String[] fields =
                new String[] {
                    "c_string",
                    "c_boolean",
                    "c_tinyint",
                    "c_smallint",
                    "c_bigint",
                    "c_float",
                    "c_double",
                    "c_decimal",
                    "c_bytes",
                    "c_int",
                    "c_date",
                    "c_timestamp"
                };

        List<String> documents = new ArrayList<>();
        ObjectMapper objectMapper = new ObjectMapper();
        Map<String, Object> doc1 = new HashMap<>();
        Object[] values1 =
                new Object[] {
                    "string",
                    Boolean.FALSE,
                    Byte.parseByte("1"),
                    Short.parseShort("1"),
                    Long.parseLong("1"),
                    Float.parseFloat("1.1"),
                    Double.parseDouble("1.1"),
                    BigDecimal.valueOf(11, 1),
                    "test".getBytes(),
                    10,
                    "2025-03-03T00:00:00.000Z",
                    1740969505487L
                };
        for (int j = 0; j < fields.length; j++) {
            doc1.put(fields[j], values1[j]);
        }
        documents.add(objectMapper.writeValueAsString(doc1));

        Map<String, Object> doc2 = new HashMap<>();
        Object[] values2 =
                new Object[] {
                    "string",
                    Boolean.FALSE,
                    Byte.parseByte("1"),
                    Short.parseShort("1"),
                    Long.parseLong("1"),
                    Float.parseFloat("1.1"),
                    Double.parseDouble("1.1"),
                    BigDecimal.valueOf(11, 1),
                    "test".getBytes(),
                    30,
                    "2025-03-03T00:00:00.000Z",
                    1740969505487L
                };
        for (int j = 0; j < fields.length; j++) {
            doc2.put(fields[j], values2[j]);
        }
        documents.add(objectMapper.writeValueAsString(doc2));

        StringBuilder requestBody = new StringBuilder();
        String indexHeader = String.format("{\"index\":{\"_index\":\"%s\"}\n", "st_index_sql");
        for (int i = 0; i < documents.size(); i++) {
            String row = documents.get(i);
            requestBody.append(indexHeader);
            requestBody.append(row);
            requestBody.append("\n");
        }
        BulkResponse response = esRestClient.bulk(requestBody.toString());
        Assertions.assertFalse(response.isErrors(), response.getResponse());
        // poll until the bulked documents are visible
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        2,
                                        esRestClient
                                                .getIndexDocsCount("st_index_sql")
                                                .get(0)
                                                .getDocsCount()));
    }

    private void createIndexDocsByName(String indexName, List<String> testDataSet) {
        StringBuilder requestBody = new StringBuilder();
        String indexHeader = String.format("{\"index\":{\"_index\":\"%s\"}\n", indexName);
        for (int i = 0; i < testDataSet.size(); i++) {
            String row = testDataSet.get(i);
            requestBody.append(indexHeader);
            requestBody.append(row);
            requestBody.append("\n");
        }
        esRestClient.bulk(requestBody.toString());
    }

    private void createIndexWithNestType() throws IOException {
        String mapping =
                IOUtils.toString(
                        ContainerUtil.getResourcesFile("/elasticsearch/st_index_nest_mapping.json")
                                .toURI(),
                        StandardCharsets.UTF_8);
        esRestClient.createIndex("st_index_nest", mapping);
        esRestClient.createIndex("st_index_nest_copy", mapping);
        BulkResponse response =
                esRestClient.bulk(
                        "{ \"index\" : { \"_index\" : \"st_index_nest\", \"_id\" : \"1\" } }\n"
                                + IOUtils.toString(
                                                ContainerUtil.getResourcesFile(
                                                                "/elasticsearch/st_index_nest_data.json")
                                                        .toURI(),
                                                StandardCharsets.UTF_8)
                                        .replace("\n", "")
                                + "\n");
        Assertions.assertFalse(response.isErrors(), response.getResponse());
        // poll until the bulked documents are visible
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        3,
                                        esRestClient
                                                .getIndexDocsCount("st_index_nest")
                                                .get(0)
                                                .getDocsCount()));
    }

    private void createIndexWithFullType() throws IOException {
        String mapping =
                IOUtils.toString(
                        ContainerUtil.getResourcesFile(
                                        "/elasticsearch/st_index_full_type_mapping.json")
                                .toURI(),
                        StandardCharsets.UTF_8);
        esRestClient.createIndex("st_index_full_type", mapping);
        BulkResponse response =
                esRestClient.bulk(
                        "{ \"index\" : { \"_index\" : \"st_index_full_type\", \"_id\" : \"1\" } }\n"
                                + IOUtils.toString(
                                                ContainerUtil.getResourcesFile(
                                                                "/elasticsearch/st_index_full_type_data.json")
                                                        .toURI(),
                                                StandardCharsets.UTF_8)
                                        .replace("\n", "")
                                + "\n");
        Assertions.assertFalse(response.isErrors(), response.getResponse());
        // poll until the bulked documents are visible
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        2,
                                        esRestClient
                                                .getIndexDocsCount("st_index_full_type")
                                                .get(0)
                                                .getDocsCount()));
    }

    private void createIndexForResourceNull(String indexName) throws IOException {
        String mapping =
                IOUtils.toString(
                        ContainerUtil.getResourcesFile(
                                        "/elasticsearch/st_index_source_without_schema_and_sink.json")
                                .toURI(),
                        StandardCharsets.UTF_8);
        esRestClient.createIndex(indexName, mapping);
    }

    /**
     * A filtered Bulk response must keep a failed item's error and omit successful item metadata.
     *
     * <p>The real server accepts one action and rejects the other as part of the same response.
     */
    @Test
    public void testFilteredBulkPreservesPartialFailure() {
        String index = "filtered_bulk_" + UUID.randomUUID();
        esRestClient.createIndex(
                index, "{\"mappings\":{\"properties\":{\"number\":{\"type\":\"integer\"}}}}");
        try {
            String action = "{\"index\":{\"_index\":\"" + index + "\"}}\n";
            BulkResponse response =
                    esRestClient.bulkForSink(
                            action
                                    + "{\"number\":7}\n"
                                    + action
                                    + "{\"number\":\"not_an_integer\"}\n");
            Assertions.assertTrue(response.isErrors(), response.getResponse());
            Assertions.assertTrue(
                    response.getResponse().contains("\"error\""), response.getResponse());
            Assertions.assertTrue(
                    response.getResponse().contains("not_an_integer"), response.getResponse());
            Assertions.assertFalse(
                    response.getResponse().contains("\"_shards\""), response.getResponse());
        } finally {
            esRestClient.dropIndex(index);
        }
    }

    @TestTemplate
    public void testElasticsearchWithSchema(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/elasticsearch/elasticsearch_source_and_sink.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        // for DSL is: {"range":{"c_int":{"gte":10,"lte":20}}}
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        mapTestDatasetForDSL(),
                                        readSinkDataWithSchema("st_index2")));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "Currently SPARK and FLINK not support adapt")
    public void testElasticsearchWithVector(TestContainer container)
            throws IOException, InterruptedException {
        String mapping =
                "{\n"
                        + "  \"mappings\": {\n"
                        + "    \"properties\": {\n"
                        + "      \"review_id\": {\"type\": \"long\"},\n"
                        + "      \"review_embedding\": {\n"
                        + "        \"type\": \"dense_vector\",\n"
                        + "        \"dims\": 1024\n"
                        + "      },\n"
                        + "      \"review_text\": {\"type\": \"text\"},\n"
                        + "      \"review_score\": {\"type\": \"float\"}\n"
                        + "    }\n"
                        + "  }\n"
                        + "}";

        // create index
        esRestClient.createIndex("vector_test", mapping);
        // poll until the index is queryable before running the job
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .until(() -> !esRestClient.getIndexDocsCount("vector_test").isEmpty());

        Container.ExecResult execResult =
                container.executeJob("/elasticsearch/fake-to-elasticsearch-vector.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        // Verify that 10 documents were inserted as specified in the config
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        10,
                                        esRestClient
                                                .getIndexDocsCount("vector_test")
                                                .get(0)
                                                .getDocsCount()));

        // Verify vector field exists in the mapping
        Map<String, BasicTypeDefine<EsType>> fieldTypes =
                esRestClient.getFieldTypeMapping("vector_test", Collections.emptyList());
        Assertions.assertTrue(fieldTypes.containsKey("review_embedding"));
    }

    @TestTemplate
    public void testElasticsearchWithPIT(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/elasticsearch/elasticsearch_source_with_pit.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        // for DSL is: {"range":{"c_int":{"gte":10,"lte":20}}}
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        mapTestDatasetForDSL(),
                                        readSinkDataWithSchema("st_index_pit")));
    }

    @TestTemplate
    public void testElasticsearchSourceWithRuntimeFields(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob(
                        "/elasticsearch/elasticsearch_source_with_runtime_fields.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), "Job should complete successfully");

        log.info("Runtime fields test completed successfully");
        log.info("Job output: {}", execResult.getStdout());
    }

    @TestTemplate
    public void testElasticsearchWithPITSlice(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/elasticsearch/elasticsearch_source_with_pit_slice.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        // for DSL is: {"range":{"c_int":{"gte":10,"lte":20}}}
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        mapTestDatasetForDSL(),
                                        readSinkDataWithSchema("st_index_pit_slice")));
    }

    @TestTemplate
    public void testElasticsearchWithPITSliceQueued(TestContainer container)
            throws IOException, InterruptedException {
        // Clear previous results so stale documents cannot hide missing splits.
        String targetIndex = "st_index_pit_slice_queued";
        if (esRestClient.checkIndexExist(targetIndex)) {
            esRestClient.dropIndex(targetIndex);
        }
        Container.ExecResult execResult =
                container.executeJob(
                        "/elasticsearch/elasticsearch_source_with_pit_slice_queued.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        // slice_max(4) > parallelism(2) forces queued splits on each reader
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        mapTestDatasetForDSL(),
                                        readSinkDataWithSchema(targetIndex)));
    }

    @TestTemplate
    public void testElasticsearchWithScrollSlice(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/elasticsearch/elasticsearch_source_with_scroll_slice.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        // for DSL is: {"range":{"c_int":{"gte":10,"lte":20}}}
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        mapTestDatasetForDSL(),
                                        readSinkDataWithSchema("st_index_scroll_slice")));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "Checkpoint restore E2E runs on Zeta")
    public void testElasticsearchCheckpointRestore(TestContainer container) throws Exception {
        Assumptions.assumeTrue(container.identifier() == TestContainerId.SEATUNNEL);

        int indexCount = 24;
        int docsPerIndex = 200;
        int totalDocs = indexCount * docsPerIndex;
        Set<Integer> expectedIds = new TreeSet<>();
        for (int idx = 0; idx < indexCount; idx++) {
            String sourceIndex = "st_es_ckpt_src_" + idx;
            StringBuilder bulkBody = new StringBuilder();
            for (int row = 0; row < docsPerIndex; row++) {
                int cInt = idx * docsPerIndex + row;
                expectedIds.add(cInt);
                bulkBody.append("{\"index\":{\"_index\":\"")
                        .append(sourceIndex)
                        .append("\"}}\n{\"c_int\":")
                        .append(cInt)
                        .append(",\"c_string\":\"doc_")
                        .append(cInt)
                        .append("\"}\n");
            }
            BulkResponse response = esRestClient.bulk(bulkBody.toString());
            Assertions.assertFalse(response.isErrors(), "Bulk insert should not have errors");
        }
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            long docs =
                                    esRestClient.getIndexDocsCount("st_es_ckpt_src_*").stream()
                                            .mapToLong(
                                                    x ->
                                                            x.getDocsCount() == null
                                                                    ? 0L
                                                                    : x.getDocsCount())
                                            .sum();
                            Assertions.assertEquals(totalDocs, docs);
                        });

        String jobId = Long.toString(System.currentTimeMillis());
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Future<Container.ExecResult> initialRun = null;
        try {
            initialRun =
                    executor.submit(
                            () ->
                                    container.executeJob(
                                            "/elasticsearch/elasticsearch_checkpoint_restore.conf",
                                            jobId));
            Set<Integer> preCheckpointCompletedSplits = new TreeSet<>();
            Awaitility.await()
                    .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .ignoreExceptions()
                    .until(
                            () -> {
                                if (container.getCompletedCheckpointCount(jobId) < 1L) {
                                    return false;
                                }
                                Set<Integer> finished =
                                        findFullyCommittedIndices(
                                                "st_es_ckpt_sink", indexCount, docsPerIndex);
                                if (finished.isEmpty()) {
                                    return false;
                                }
                                preCheckpointCompletedSplits.addAll(finished);
                                return true;
                            });
            Assertions.assertTrue(
                    preCheckpointCompletedSplits.size() < indexCount,
                    "Expected remaining unread splits before savepoint");
            long checkpointsAtCompletion = container.getCompletedCheckpointCount(jobId);
            Awaitility.await()
                    .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .until(
                            () ->
                                    container.getCompletedCheckpointCount(jobId)
                                            >= checkpointsAtCompletion + 1L);

            Container.ExecResult savepoint = container.savepointJob(jobId);
            Assertions.assertEquals(0, savepoint.getExitCode(), savepoint.getStderr());
            Container.ExecResult initialResult = initialRun.get(60, TimeUnit.SECONDS);
            Assertions.assertEquals(0, initialResult.getExitCode(), initialResult.getStderr());

            int sentinelId = 999999;
            StringBuilder sentinelBulk = new StringBuilder();
            for (int completedIdx : preCheckpointCompletedSplits) {
                sentinelBulk
                        .append("{\"index\":{\"_index\":\"st_es_ckpt_src_")
                        .append(completedIdx)
                        .append("\"}}\n{\"c_int\":")
                        .append(sentinelId)
                        .append(",\"c_string\":\"sentinel_")
                        .append(completedIdx)
                        .append("\"}\n");
            }
            BulkResponse sentinelResp = esRestClient.bulk(sentinelBulk.toString());
            Assertions.assertFalse(sentinelResp.isErrors(), "Sentinel bulk should not fail");
            long expectedSourceDocsWithSentinels =
                    (long) totalDocs + preCheckpointCompletedSplits.size();
            Awaitility.await()
                    .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .ignoreExceptions()
                    .untilAsserted(
                            () -> {
                                long docs =
                                        esRestClient.getIndexDocsCount("st_es_ckpt_src_*").stream()
                                                .mapToLong(
                                                        x ->
                                                                x.getDocsCount() == null
                                                                        ? 0L
                                                                        : x.getDocsCount())
                                                .sum();
                                Assertions.assertEquals(expectedSourceDocsWithSentinels, docs);
                            });

            String logsBeforeRestore = container.getServerLogs();
            String restoreJobId = Long.toString(Long.parseLong(jobId) + 1L);
            Container.ExecResult restored =
                    container.restoreJobWithCheckpoint(
                            "/elasticsearch/elasticsearch_checkpoint_restore.conf",
                            jobId,
                            restoreJobId);
            Assertions.assertEquals(0, restored.getExitCode(), restored.getStderr());
            String restoredLogs = container.getServerLogs().substring(logsBeforeRestore.length());
            Assertions.assertTrue(restoredLogs.contains("restore with CHECKPOINT"));
            Set<Integer> restoredSplitIndices =
                    assertUniqueSplitDeliveriesInRestoredAttempt(
                            restoredLogs, "st_es_ckpt_src_(\\d+)");
            Assertions.assertTrue(
                    Collections.disjoint(preCheckpointCompletedSplits, restoredSplitIndices),
                    "Completed splits "
                            + preCheckpointCompletedSplits
                            + " must not be re-assigned in restored attempt: "
                            + restoredSplitIndices);

            Awaitility.await()
                    .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .ignoreExceptions()
                    .untilAsserted(
                            () -> {
                                Map<Integer, Integer> counts =
                                        readCheckpointSinkIdCounts("st_es_ckpt_sink");
                                Assertions.assertFalse(
                                        counts.containsKey(sentinelId),
                                        "Completed split sentinel leaked into sink on restore");
                                Assertions.assertEquals(expectedIds, counts.keySet());
                                for (Map.Entry<Integer, Integer> entry : counts.entrySet()) {
                                    int splitIdx = entry.getKey() / docsPerIndex;
                                    int maxAllowed =
                                            preCheckpointCompletedSplits.contains(splitIdx) ? 1 : 2;
                                    Assertions.assertTrue(
                                            entry.getValue() >= 1 && entry.getValue() <= maxAllowed,
                                            "Unexpected count "
                                                    + entry.getValue()
                                                    + " for id="
                                                    + entry.getKey()
                                                    + " (splitIdx="
                                                    + splitIdx
                                                    + ", preCheckpointCompleted="
                                                    + preCheckpointCompletedSplits
                                                    + ")");
                                }
                            });
        } finally {
            if (initialRun != null && !initialRun.isDone()) {
                try {
                    container.cancelJob(jobId);
                } catch (Exception ignored) {
                    // Best-effort cleanup when canceling an unfinished initial job.
                }
                initialRun.cancel(true);
            }
            executor.shutdownNow();
        }
    }

    private static Set<Integer> assertUniqueSplitDeliveriesInRestoredAttempt(
            String restoredLogs, String indexRegex) {
        Pattern assignLine = Pattern.compile("Assign splits \\[(.*)\\] to reader (\\d+)");
        Pattern splitIndex = Pattern.compile(indexRegex);
        Map<Integer, Integer> deliveriesByIndex = new HashMap<>();
        for (String line : restoredLogs.split("\\R")) {
            Matcher lineMatcher = assignLine.matcher(line);
            if (lineMatcher.find()) {
                Matcher indexMatcher = splitIndex.matcher(lineMatcher.group(1));
                while (indexMatcher.find()) {
                    deliveriesByIndex.merge(
                            Integer.valueOf(indexMatcher.group(1)), 1, Integer::sum);
                }
            }
        }
        Assertions.assertFalse(
                deliveriesByIndex.isEmpty(),
                "Expected restored attempt to deliver remaining unread splits");
        deliveriesByIndex.forEach(
                (idx, count) ->
                        Assertions.assertEquals(
                                1,
                                count,
                                "Expected split " + idx + " to be delivered once on restore"));
        return deliveriesByIndex.keySet();
    }

    private Set<Integer> findFullyCommittedIndices(
            String sinkIndex, int indexCount, int docsPerIndex) {
        Map<Integer, Integer> sinkCounts = readCheckpointSinkIdCounts(sinkIndex);
        Set<Integer> finished = new TreeSet<>();
        for (int idx = 0; idx < indexCount; idx++) {
            boolean allPresent = true;
            int start = idx * docsPerIndex;
            int end = start + docsPerIndex;
            for (int id = start; id < end; id++) {
                if (!sinkCounts.containsKey(id)) {
                    allPresent = false;
                    break;
                }
            }
            if (allPresent) {
                finished.add(idx);
            }
        }
        return finished;
    }

    private Map<Integer, Integer> readCheckpointSinkIdCounts(String indexName) {
        Map<Integer, Integer> counts = new HashMap<>();
        ScrollResult result =
                esRestClient.searchByScroll(
                        indexName, Arrays.asList("c_int"), queryAll(), "1m", 500);
        String scrollId = result.getScrollId();
        try {
            while (result.getDocs() != null && !result.getDocs().isEmpty()) {
                for (Map<String, Object> doc : result.getDocs()) {
                    counts.merge(Integer.valueOf(doc.get("c_int").toString()), 1, Integer::sum);
                }
                result = esRestClient.searchWithScrollId(scrollId, "1m");
                scrollId = result.getScrollId();
            }
        } finally {
            if (scrollId != null && !scrollId.isEmpty()) {
                esRestClient.clearScroll(scrollId);
            }
        }
        return counts;
    }

    @TestTemplate
    public void testElasticsearchWithNestSchema(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/elasticsearch/elasticsearch_source_and_sink_with_nest.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        String data =
                "{\"address\":[{\"zipcode\":\"10001\",\"city\":\"New York\",\"street\":\"123 Main St\"},"
                        + "{\"zipcode\":\"90001\",\"city\":\"Los Angeles\",\"street\":\"456 Elm St\"}],\"name\":\"John Doe\"}";

        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        Lists.newArrayList(data),
                                        readSinkDataWithNestSchema("st_index_nest_copy")));
    }

    @TestTemplate
    public void testElasticsearchWithSql(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/elasticsearch/elasticsearch_source_with_sql.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
    }

    @TestTemplate
    public void testElasticsSearchWithMultiSourceByFilter(TestContainer container)
            throws InterruptedException, IOException {
        // read read_filter_index1,read_filter_index2
        // write into read_filter_index1_copy,read_filter_index2_copy
        createIndexDocsByName("read_filter_index1", testDataset1);
        createIndexDocsByName("read_filter_index2", testDataset2);

        Container.ExecResult execResult =
                container.executeJob(
                        "/elasticsearch/elasticsearch_multi_source_and_sink_by_filter.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        HashMap<String, Object> rangeParam = new HashMap<>();
        rangeParam.put("gte", 10);
        rangeParam.put("lte", 20);
        HashMap<String, Object> range1 = new HashMap<>();
        range1.put("c_int", rangeParam);
        Map<String, Object> query1 = new HashMap<>();
        query1.put("range", range1);

        Map<String, Object> query2 = new HashMap<>();
        HashMap<String, Object> range2 = new HashMap<>();
        range2.put("c_int2", rangeParam);
        query2.put("range", range2);

        List<String> index1Data =
                mapTestDatasetForDSL(
                        // use testDataset1
                        testDataset1,
                        // filter testDataset1 match sinkData1
                        doc -> {
                            if (doc.has("c_int")) {
                                int cInt = doc.get("c_int").asInt();
                                return cInt >= 10 && cInt <= 20;
                            }
                            return false;
                        },
                        // mapping document all field to string
                        JsonNode::toString);

        List<String> index2Data =
                mapTestDatasetForDSL(
                        testDataset2,
                        // use customer predicate filter data to match sinkData2
                        doc -> {
                            if (doc.has("c_int2")) {
                                int cInt = doc.get("c_int2").asInt();
                                return cInt >= 10 && cInt <= 20;
                            }
                            return false;
                        },
                        // mapping doc to string,keep only three fields
                        doc -> {
                            Map<String, Object> map = new HashMap<>();
                            map.put("c_int2", doc.get("c_int2"));
                            map.put("c_null2", doc.get("c_null2"));
                            map.put("c_date2", doc.get("c_date2"));
                            return JsonUtils.toJsonString(map);
                        });

        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            Set<String> sinkData1 =
                                    new HashSet<>(
                                            getDocsWithTransformDate(
                                                    // read all field
                                                    Collections.emptyList(),
                                                    // read indexName
                                                    "read_filter_index1_copy",
                                                    // allowed c_null serialized if null
                                                    Lists.newArrayList("c_null"),
                                                    // query condition
                                                    query1,
                                                    // transformDate field:c_date
                                                    Lists.newArrayList("c_date"),
                                                    // order field
                                                    "c_int"));
                            Assertions.assertEquals(sinkData1.size(), index1Data.size());
                            index1Data.forEach(sinkData1::remove);
                            // data is completely consistent, and the size is zero after deletion
                            Assertions.assertEquals(0, sinkData1.size());

                            Set<String> sinkData2 =
                                    new HashSet<>(
                                            getDocsWithTransformDate(
                                                    // read three fields from index
                                                    Lists.newArrayList(
                                                            "c_int2", "c_null2", "c_date2"),
                                                    "read_filter_index2_copy",
                                                    //// allowed c_null serialized if null
                                                    Lists.newArrayList("c_null2"),
                                                    query2,
                                                    // // transformDate field:c_date2
                                                    Lists.newArrayList("c_date2"),
                                                    // order by c_int2
                                                    "c_int2"));
                            Assertions.assertEquals(sinkData2.size(), index2Data.size());
                            index2Data.forEach(sinkData2::remove);
                            Assertions.assertEquals(0, sinkData2.size());
                        });
    }

    @TestTemplate
    public void testElasticsearchWithMultiSink(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/elasticsearch/fakesource_to_elasticsearch_multi_sink.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        List<String> source5 =
                Lists.newArrayList(
                        "id",
                        "c_bool",
                        "c_tinyint",
                        "c_smallint",
                        "c_int",
                        "c_bigint",
                        "c_float",
                        "c_double",
                        "c_decimal",
                        "c_string");
        List<String> source6 =
                Lists.newArrayList(
                        "id",
                        "c_bool",
                        "c_tinyint",
                        "c_smallint",
                        "c_int",
                        "c_bigint",
                        "c_float",
                        "c_double",
                        "c_decimal");
        List<String> sinkIndexData5 = readMultiSinkData("st_index5", source5);
        List<String> sinkIndexData6 = readMultiSinkData("st_index6", source6);
        String stIndex5 =
                "{\"c_smallint\":2,\"c_string\":\"NEW\",\"c_float\":4.3,\"c_double\":5.3,\"c_decimal\":6.3,\"id\":1,\"c_int\":3,\"c_bigint\":4,\"c_bool\":true,\"c_tinyint\":1}";
        String stIndex6 =
                "{\"c_smallint\":2,\"c_float\":4.3,\"c_double\":5.3,\"c_decimal\":6.3,\"id\":1,\"c_int\":3,\"c_bigint\":4,\"c_bool\":true,\"c_tinyint\":1}";
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    Lists.newArrayList(stIndex5),
                                    readMultiSinkData("st_index5", source5));
                            Assertions.assertIterableEquals(
                                    Lists.newArrayList(stIndex6),
                                    readMultiSinkData("st_index6", source6));
                        });
    }

    @TestTemplate
    public void testCompositeKeyEncodingAvoidsDocumentIdCollisions(TestContainer container)
            throws Exception {
        Container.ExecResult result =
                container.executeJob("/elasticsearch/elasticsearch_composite_key_encoding.conf");
        Assertions.assertEquals(0, result.getExitCode());

        // Two rows whose legacy delimiter-joined IDs would collide ("1_1_2") must survive as two
        // distinct documents when LENGTH_PREFIXED encoding is enabled.
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        2L,
                                        esRestClient
                                                .getIndexDocsCount("st_id_encoding")
                                                .get(0)
                                                .getDocsCount()));
    }

    @TestTemplate
    public void testElasticsearchWithFullType(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/elasticsearch/elasticsearch_source_and_sink_full_type.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        1,
                                        esRestClient
                                                .getIndexDocsCount("st_index_full_type_target")
                                                .get(0)
                                                .getDocsCount()));
    }

    /**
     * The real transport decides which node type a field value has, and the reader has to convert
     * that type instead of a synthetic one: a float field comes back as a float node, and a long
     * above 2^53 must not be routed through a double. The source writes what it read into another
     * index, so the assertion is on the named values of the round trip.
     */
    @TestTemplate
    public void testElasticsearchSourceKeepsTheTransportNumberTypes(TestContainer container)
            throws IOException, InterruptedException {
        String sourceIndex = "st_index_transport_types";
        String targetIndex = "st_index_transport_types_target";
        String mapping =
                "{"
                        + "  \"mappings\": {"
                        + "    \"properties\": {"
                        + "      \"c_int\": { \"type\": \"integer\" },"
                        + "      \"c_long\": { \"type\": \"long\" },"
                        + "      \"c_float\": { \"type\": \"float\" },"
                        + "      \"c_double\": { \"type\": \"double\" },"
                        + "      \"c_boolean\": { \"type\": \"boolean\" },"
                        + "      \"c_text\": { \"type\": \"keyword\" }"
                        + "    }"
                        + "  }"
                        + "}";
        if (esRestClient.checkIndexExist(sourceIndex)) {
            esRestClient.dropIndex(sourceIndex);
        }
        if (esRestClient.checkIndexExist(targetIndex)) {
            esRestClient.dropIndex(targetIndex);
        }
        esRestClient.createIndex(sourceIndex, mapping);
        String document =
                "{\"c_int\":7,\"c_long\":9007199254740993,\"c_float\":1.1,"
                        + "\"c_double\":2.25,\"c_boolean\":true,\"c_text\":\"transport\"}";
        String bulkRequest = "{\"index\":{\"_index\":\"" + sourceIndex + "\"}}\n" + document + "\n";
        Assertions.assertFalse(
                esRestClient.bulk(bulkRequest).isErrors(), "The bulk insert must succeed");
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        1,
                                        esRestClient
                                                .getIndexDocsCount(sourceIndex)
                                                .get(0)
                                                .getDocsCount()));

        Container.ExecResult execResult =
                container.executeJob(
                        "/elasticsearch/elasticsearch_source_with_transport_types.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        List<String> fields =
                Arrays.asList("c_int", "c_long", "c_float", "c_double", "c_boolean", "c_text");
        Map<String, Object> query = new HashMap<>();
        query.put("match_all", new HashMap<>());
        // Wait only for the document to become visible. The value assertions run once, outside
        // the exception-tolerant poll, so a representation failure cannot be reported as a
        // timeout.
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        1,
                                        esRestClient
                                                .getIndexDocsCount(targetIndex)
                                                .get(0)
                                                .getDocsCount()));

        ScrollResult result = esRestClient.searchByScroll(targetIndex, fields, query, "1m", 1000);
        try {
            Assertions.assertEquals(1, result.getDocs().size());
            Map<String, Object> doc = result.getDocs().get(0);
            // EsRestClient keeps non-text values as the transport JSON node, not as Number, so
            // read them through the typed accessors instead of casting.
            JsonNode intNode = jsonNode(doc, "c_int");
            Assertions.assertTrue(
                    intNode.isIntegralNumber(), "c_int must arrive as an integral JSON node");
            Assertions.assertEquals(7, intNode.intValue());

            JsonNode longNode = jsonNode(doc, "c_long");
            Assertions.assertTrue(
                    longNode.isIntegralNumber(), "c_long must arrive as an integral JSON node");
            Assertions.assertEquals(
                    9007199254740993L,
                    longNode.longValue(),
                    "a long above 2^53 must not be routed through a double");

            JsonNode floatNode = jsonNode(doc, "c_float");
            Assertions.assertTrue(floatNode.isNumber(), "c_float must arrive as a JSON number");
            Assertions.assertEquals(
                    1.1f,
                    floatNode.floatValue(),
                    0.0f,
                    "a real float response must reach the FLOAT column");

            JsonNode doubleNode = jsonNode(doc, "c_double");
            Assertions.assertTrue(doubleNode.isNumber(), "c_double must arrive as a JSON number");
            Assertions.assertEquals(2.25d, doubleNode.doubleValue(), 0.0d);

            JsonNode booleanNode = jsonNode(doc, "c_boolean");
            Assertions.assertTrue(
                    booleanNode.isBoolean(), "c_boolean must arrive as a JSON boolean");
            Assertions.assertTrue(booleanNode.booleanValue());
            Assertions.assertEquals("transport", doc.get("c_text"));
        } finally {
            esRestClient.clearScroll(result.getScrollId());
        }
    }

    private static JsonNode jsonNode(Map<String, Object> doc, String field) {
        Object value = doc.get(field);
        Assertions.assertTrue(
                value instanceof JsonNode,
                field
                        + " must keep the transport JSON node, but was "
                        + (value == null ? "null" : value.getClass().getName()));
        return (JsonNode) value;
    }

    @TestTemplate
    public void testFakeSourceToElasticsearchWithUpperCaseIndex(TestContainer container) {
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        Container.ExecResult execResult =
                                container.executeJob(
                                        "/elasticsearch/fakesource_to_elasticsearch_with_upper_case_index.conf");
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                    return null;
                });
        Awaitility.await()
                .atMost(120, TimeUnit.SECONDS)
                .ignoreExceptions()
                .pollInterval(3, TimeUnit.SECONDS)
                .pollDelay(10, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    20,
                                    esRestClient
                                            .getIndexDocsCount("st_fake_table")
                                            .get(0)
                                            .getDocsCount());
                        });
    }

    @TestTemplate
    public void testElasticsearchWithoutSchema(TestContainer container)
            throws IOException, InterruptedException {

        Container.ExecResult execResult =
                container.executeJob(
                        "/elasticsearch/elasticsearch_source_without_schema_and_sink.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        // for DSL is: {"range":{"c_int":{"gte":10,"lte":20}}}
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        mapTestDatasetForDSL(),
                                        readSinkDataWithOutSchema("st_index4")));
    }

    private List<String> generateTestDataSet1() throws JsonProcessingException {
        String[] fields =
                new String[] {
                    "c_map",
                    "c_array",
                    "c_string",
                    "c_boolean",
                    "c_tinyint",
                    "c_smallint",
                    "c_bigint",
                    "c_float",
                    "c_double",
                    "c_decimal",
                    "c_bytes",
                    "c_int",
                    "c_date",
                    "c_timestamp",
                    "c_null"
                };

        List<String> documents = new ArrayList<>();
        ObjectMapper objectMapper = new ObjectMapper();
        for (int i = 0; i < 100; i++) {
            Map<String, Object> doc = new HashMap<>();
            Object[] values =
                    new Object[] {
                        Collections.singletonMap("key", Short.parseShort(String.valueOf(i))),
                        new Byte[] {Byte.parseByte("1"), Byte.parseByte("2"), Byte.parseByte("3")},
                        "string",
                        Boolean.FALSE,
                        Byte.parseByte("1"),
                        Short.parseShort("1"),
                        Long.parseLong("1"),
                        Float.parseFloat("1.1"),
                        Double.parseDouble("1.1"),
                        BigDecimal.valueOf(11, 1),
                        "test".getBytes(),
                        i,
                        LocalDate.now().toString(),
                        System.currentTimeMillis(),
                        // Null values are also a basic use case for testing
                        null
                    };
            for (int j = 0; j < fields.length; j++) {
                doc.put(fields[j], values[j]);
            }
            documents.add(objectMapper.writeValueAsString(doc));
        }
        return documents;
    }

    private List<String> generateTestDataSet2() throws JsonProcessingException {
        String[] fields =
                new String[] {
                    "c_map2",
                    "c_array2",
                    "c_string2",
                    "c_boolean2",
                    "c_tinyint2",
                    "c_smallint2",
                    "c_bigint2",
                    "c_float2",
                    "c_double2",
                    "c_decimal2",
                    "c_bytes2",
                    "c_int2",
                    "c_date2",
                    "c_timestamp2",
                    "c_null2"
                };

        List<String> documents = new ArrayList<>();
        ObjectMapper objectMapper = new ObjectMapper();
        for (int i = 0; i < 100; i++) {
            Map<String, Object> doc = new HashMap<>();
            Object[] values =
                    new Object[] {
                        Collections.singletonMap("key2", Short.parseShort(String.valueOf(i))),
                        new Byte[] {
                            Byte.parseByte("11"), Byte.parseByte("22"), Byte.parseByte("33")
                        },
                        "string2",
                        Boolean.FALSE,
                        Byte.parseByte("2"),
                        Short.parseShort("2"),
                        Long.parseLong("2"),
                        Float.parseFloat("2.2"),
                        Double.parseDouble("2.2"),
                        BigDecimal.valueOf(22, 1),
                        "test2".getBytes(),
                        i,
                        LocalDate.now().toString(),
                        System.currentTimeMillis(),
                        // Null values are also a basic use case for testing
                        null
                    };
            for (int j = 0; j < fields.length; j++) {
                doc.put(fields[j], values[j]);
            }
            documents.add(objectMapper.writeValueAsString(doc));
        }
        return documents;
    }

    private List<String> readSinkDataWithOutSchema(String indexName) {
        Map<String, BasicTypeDefine<EsType>> esFieldType =
                esRestClient.getFieldTypeMapping(indexName, Lists.newArrayList());
        List<String> source = new ArrayList<>(esFieldType.keySet());
        return getDocsWithTransformDate(source, indexName);
    }

    // Null values are also a basic use case for testing
    // To ensure consistency in comparisons, we need to explicitly serialize null values.
    private List<String> readSinkDataWithOutSchema(
            String indexName, List<String> nullAllowedFields) {
        Map<String, BasicTypeDefine<EsType>> esFieldType =
                esRestClient.getFieldTypeMapping(indexName, Lists.newArrayList());
        List<String> source = new ArrayList<>(esFieldType.keySet());
        return getDocsWithTransformDate(source, indexName, nullAllowedFields);
    }

    // The timestamp type in Elasticsearch is incompatible with that in Seatunnel,
    // and we need to handle the conversion here.
    private List<String> readSinkDataWithSchema(String index) {
        List<String> source =
                Lists.newArrayList(
                        "c_map",
                        "c_array",
                        "c_string",
                        "c_boolean",
                        "c_tinyint",
                        "c_smallint",
                        "c_bigint",
                        "c_float",
                        "c_double",
                        "c_decimal",
                        "c_bytes",
                        "c_int",
                        "c_date",
                        "c_timestamp",
                        "c_null");
        return getDocsWithTransformTimestamp(source, index);
    }

    private List<String> readSinkDataWithNestSchema(String index) {
        List<String> source = Lists.newArrayList("name", "address");
        return getDocsWithNestType(source, index);
    }

    private List<String> readMultiSinkData(String index, List<String> source) {
        Map<String, Object> query = new HashMap<>();
        query.put("match_all", Maps.newHashMap());

        ScrollResult scrollResult = esRestClient.searchByScroll(index, source, query, "1m", 1000);
        scrollResult
                .getDocs()
                .forEach(
                        x -> {
                            x.remove("_index");
                            x.remove("_type");
                            x.remove("_id");
                        });
        List<String> docs =
                scrollResult.getDocs().stream()
                        .sorted(
                                Comparator.comparingInt(
                                        o -> Integer.valueOf(o.get("c_int").toString())))
                        .map(JsonUtils::toJsonString)
                        .collect(Collectors.toList());
        return docs;
    }

    private List<String> getDocsWithTransformTimestamp(List<String> source, String index) {
        HashMap<String, Object> rangeParam = new HashMap<>();
        rangeParam.put("gte", 10);
        rangeParam.put("lte", 20);
        HashMap<String, Object> range = new HashMap<>();
        range.put("c_int", rangeParam);
        Map<String, Object> query = new HashMap<>();
        query.put("range", range);
        ScrollResult scrollResult = esRestClient.searchByScroll(index, source, query, "1m", 1000);
        scrollResult
                .getDocs()
                .forEach(
                        x -> {
                            x.remove("_index");
                            x.remove("_type");
                            x.remove("_id");
                            x.replace(
                                    "c_timestamp",
                                    LocalDateTime.parse(x.get("c_timestamp").toString())
                                            .toInstant(ZoneOffset.UTC)
                                            .toEpochMilli());
                        });
        List<String> docs =
                scrollResult.getDocs().stream()
                        .sorted(
                                Comparator.comparingInt(
                                        o -> Integer.valueOf(o.get("c_int").toString())))
                        .map(JsonUtils::toJsonString)
                        .collect(Collectors.toList());
        return docs;
    }

    private List<String> getDocsWithNestType(List<String> source, String index) {
        Map<String, Object> query = new HashMap<>();
        query.put("match_all", new HashMap<>());
        ScrollResult scrollResult = esRestClient.searchByScroll(index, source, query, "1m", 1000);
        scrollResult
                .getDocs()
                .forEach(
                        x -> {
                            x.remove("_index");
                            x.remove("_type");
                            x.remove("_id");
                        });
        List<String> docs =
                scrollResult.getDocs().stream()
                        .map(JsonUtils::toJsonString)
                        .collect(Collectors.toList());
        return docs;
    }

    private List<String> getDocsWithTransformDate(List<String> source, String index) {
        return getDocsWithTransformDate(source, index, Collections.emptyList());
    }

    /**
     * use default query: c_int >= 10 and c_int <=20
     *
     * @param source The field to be read
     * @param index indexName
     * @param nullAllowedFields If the value of the field is null, it will be serialized to 'null'
     * @return serialized data as jsonString
     */
    private List<String> getDocsWithTransformDate(
            List<String> source, String index, List<String> nullAllowedFields) {
        HashMap<String, Object> rangeParam = new HashMap<>();
        rangeParam.put("gte", 10);
        rangeParam.put("lte", 20);
        HashMap<String, Object> range = new HashMap<>();
        range.put("c_int", rangeParam);
        Map<String, Object> query = new HashMap<>();
        query.put("range", range);
        ScrollResult scrollResult = esRestClient.searchByScroll(index, source, query, "1m", 1000);
        scrollResult
                .getDocs()
                .forEach(
                        x -> {
                            x.remove("_index");
                            x.remove("_type");
                            x.remove("_id");
                            for (String field : nullAllowedFields) {
                                if (!x.containsKey(field)) {
                                    x.put(field, null);
                                }
                            }
                            x.replace(
                                    "c_date",
                                    LocalDate.parse(
                                                    x.get("c_date").toString(),
                                                    DateTimeFormatter.ofPattern(
                                                            "yyyy-MM-dd'T'HH:mm"))
                                            .toString());
                        });
        List<String> docs =
                scrollResult.getDocs().stream()
                        .sorted(
                                Comparator.comparingInt(
                                        o -> Integer.valueOf(o.get("c_int").toString())))
                        .map(JsonUtils::toJsonString)
                        .collect(Collectors.toList());
        return docs;
    }

    /**
     * use customer query read data
     *
     * @param source The field to be read
     * @param index read index
     * @param nullAllowedFields If the value of the field is null, it will be serialized to 'null'
     * @param query dls query
     * @param dateFields dateField will format with yyyy-MM-dd'T'HH:mm
     * @param orderField how to oder data
     * @return serialized data as jsonString
     */
    private List<String> getDocsWithTransformDate(
            List<String> source,
            String index,
            List<String> nullAllowedFields,
            Map<String, Object> query,
            List<String> dateFields,
            String orderField) {
        ScrollResult scrollResult = esRestClient.searchByScroll(index, source, query, "1m", 1000);
        scrollResult
                .getDocs()
                .forEach(
                        x -> {
                            x.remove("_index");
                            x.remove("_type");
                            x.remove("_id");
                            for (String field : nullAllowedFields) {
                                if (!x.containsKey(field)) {
                                    x.put(field, null);
                                }
                            }
                            for (String dateField : dateFields) {
                                if (x.containsKey(dateField)) {
                                    x.replace(
                                            dateField,
                                            LocalDate.parse(
                                                            x.get(dateField).toString(),
                                                            DateTimeFormatter.ofPattern(
                                                                    "yyyy-MM-dd'T'HH:mm"))
                                                    .toString());
                                }
                            }
                        });
        List<String> docs =
                scrollResult.getDocs().stream()
                        .sorted(
                                Comparator.comparingInt(
                                        o -> Integer.parseInt(o.get(orderField).toString())))
                        .map(JsonUtils::toJsonString)
                        .collect(Collectors.toList());
        return docs;
    }

    /**
     * default testDataset1
     *
     * @return testDataset1 as jsonString array
     */
    private List<String> mapTestDatasetForDSL() {
        return mapTestDatasetForDSL(testDataset1);
    }

    /**
     * default query filter,c_int >=10 and c_int <= 20
     *
     * @param testDataset testDataset
     * @return c_int >=10 and c_int <= 20 filtered data
     */
    private List<String> mapTestDatasetForDSL(List<String> testDataset) {
        return testDataset.stream()
                .map(JsonUtils::parseObject)
                .filter(
                        node -> {
                            if (node.hasNonNull("c_int")) {
                                int cInt = node.get("c_int").asInt();
                                return cInt >= 10 && cInt <= 20;
                            }
                            return false;
                        })
                .map(JsonNode::toString)
                .collect(Collectors.toList());
    }

    private List<String> mapTestDatasetForNest(List<String> testDataset) {
        return testDataset.stream()
                .map(JsonUtils::parseObject)
                .map(JsonNode::toString)
                .collect(Collectors.toList());
    }

    /**
     * Use custom filtering criteria to query data
     *
     * @param testDataset testDataset
     * @param predicate customer query filter
     * @param mapStrFunc mapping doc to string
     * @return filtered data
     */
    private List<String> mapTestDatasetForDSL(
            List<String> testDataset,
            Predicate<ObjectNode> predicate,
            Function<ObjectNode, String> mapStrFunc) {
        return testDataset.stream()
                .map(JsonUtils::parseObject)
                .filter(predicate)
                .map(mapStrFunc)
                .collect(Collectors.toList());
    }

    @AfterEach
    @Override
    public void tearDown() {
        if (Objects.nonNull(esRestClient)) {
            esRestClient.close();
        }
        container.close();
    }

    @Test
    public void testCatalog() throws JsonProcessingException {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("username", "elastic");
        configMap.put("password", "elasticsearch");
        configMap.put(
                "hosts", Collections.singletonList("https://" + container.getHttpHostAddress()));
        configMap.put("index", "st_index3");
        configMap.put("tls_verify_certificate", false);
        configMap.put("tls_verify_hostname", false);
        configMap.put("index_type", "st");

        final ElasticSearchCatalog elasticSearchCatalog =
                new ElasticSearchCatalog("Elasticsearch", "", ReadonlyConfig.fromMap(configMap));
        elasticSearchCatalog.open();

        TablePath tablePath = TablePath.of("", "st_index3");

        // Verify index does not exist initially
        final boolean existsBefore = elasticSearchCatalog.tableExists(tablePath);
        Assertions.assertFalse(existsBefore, "Index should not exist initially");

        // Create index
        elasticSearchCatalog.createTable(tablePath, null, false);
        final boolean existsAfter = elasticSearchCatalog.tableExists(tablePath);
        Assertions.assertTrue(existsAfter, "Index should be created");

        // Generate and add multiple records
        List<String> data = generateTestData();
        StringBuilder requestBody = new StringBuilder();
        String indexHeader = "{\"index\":{\"_index\":\"st_index3\"}}\n";
        for (String record : data) {
            requestBody.append(indexHeader);
            requestBody.append(record);
            requestBody.append("\n");
        }
        esRestClient.bulk(requestBody.toString());

        // Verify data exists
        List<String> sourceFields = Arrays.asList("field1", "field2");
        Map<String, Object> query = new HashMap<>();
        query.put("match_all", new HashMap<>());
        // poll until the bulked data is visible
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        esRestClient
                                                .searchByScroll(
                                                        "st_index3", sourceFields, query, "1m", 100)
                                                .getDocs()
                                                .isEmpty(),
                                        "Data should exist in the index"));

        // Truncate the table
        elasticSearchCatalog.truncateTable(tablePath, false);
        // poll until the deletion is visible
        Awaitility.await()
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        esRestClient
                                                .searchByScroll(
                                                        "st_index3", sourceFields, query, "1m", 100)
                                                .getDocs()
                                                .isEmpty(),
                                        "Data should be deleted from the index"));

        // Drop the table
        elasticSearchCatalog.dropTable(tablePath, false);
        Assertions.assertFalse(
                elasticSearchCatalog.tableExists(tablePath), "Index should be dropped");

        // st_index always exist
        Assertions.assertThrows(
                DatabaseAlreadyExistException.class,
                () -> elasticSearchCatalog.createDatabase(TablePath.of("", "st_index"), false));
        Assertions.assertDoesNotThrow(
                () -> elasticSearchCatalog.createDatabase(TablePath.of("", "st_index"), true));

        // create index
        Assertions.assertDoesNotThrow(
                () -> elasticSearchCatalog.createTable(TablePath.of("", "tmp_index"), null, false));
        Assertions.assertDoesNotThrow(
                () -> elasticSearchCatalog.dropDatabase(TablePath.of("", "tmp_index"), false));
        Assertions.assertThrows(
                DatabaseNotExistException.class,
                () -> elasticSearchCatalog.dropDatabase(TablePath.of("", "tmp_index"), false));

        elasticSearchCatalog.close();
    }

    private List<String> generateTestData() throws JsonProcessingException {
        List<String> data = new ArrayList<>();
        ObjectMapper objectMapper = new ObjectMapper();
        for (int i = 0; i < 10; i++) {
            Map<String, Object> record = new HashMap<>();
            record.put("field1", "value" + i);
            record.put("field2", i);
            data.add(objectMapper.writeValueAsString(record));
        }
        return data;
    }

    @Test
    public void testScrollAndSqlCursorResourceCleanup() throws Exception {

        String scrollId = null;
        try {
            List<String> source = Arrays.asList("c_string", "c_int");
            Map<String, Object> query = new HashMap<>();
            query.put("match_all", Collections.emptyMap());

            ScrollResult result = esRestClient.searchByScroll("st_index", source, query, "1m", 5);
            scrollId = result.getScrollId();
            Assertions.assertNotNull(scrollId, "Scroll ID should not be null");

            int totalDocs = result.getDocs().size();
            while (result.getDocs() != null && !result.getDocs().isEmpty()) {
                result = esRestClient.searchWithScrollId(scrollId, "1m");
                scrollId = result.getScrollId();
                if (result.getDocs() != null) {
                    totalDocs += result.getDocs().size();
                }
            }
            log.info("Retrieved {} documents via Scroll API", totalDocs);

        } finally {
            if (scrollId != null) {
                boolean cleaned = esRestClient.clearScroll(scrollId);
                Assertions.assertTrue(cleaned, "Scroll context should be successfully cleaned up");
            }
        }
    }

    private List<String> generateRuntimeTestData() throws IOException {
        List<String> testData = new ArrayList<>();

        Map<String, Object> doc = new HashMap<>();
        doc.put("c_string", "test_1");
        doc.put("c_int", 10);
        doc.put("c_timestamp", "2024-01-15T10:00:00");
        testData.add(OBJECT_MAPPER.writeValueAsString(doc));

        return testData;
    }

    /**
     * elastic query all dsl
     *
     * @return elastic query all dsl
     */
    private Map<String, Object> queryAll() {
        //  "query": {
        //    "match_all": {}
        //  }
        Map<String, Object> matchAll = new HashMap<>();
        matchAll.put("match_all", new HashMap<>());
        return matchAll;
    }
}
