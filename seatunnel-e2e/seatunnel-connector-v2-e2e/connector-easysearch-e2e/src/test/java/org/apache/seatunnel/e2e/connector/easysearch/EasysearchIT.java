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

package org.apache.seatunnel.e2e.connector.easysearch;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.google.common.collect.Lists;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.Catalog;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.exception.CatalogException;
import org.apache.seatunnel.api.table.catalog.exception.DatabaseAlreadyExistException;
import org.apache.seatunnel.api.table.catalog.exception.DatabaseNotExistException;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.easysearch.catalog.EasysearchCatalog;
import org.apache.seatunnel.connectors.seatunnel.easysearch.client.EasysearchClient;
import org.apache.seatunnel.connectors.seatunnel.easysearch.dto.source.ScrollResult;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.container.TestContainerId;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerLoggerFactory;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
public class EasysearchIT extends TestSuiteBase implements TestResource {

    private static final String EZS_DOCKER_IMAGE = "infinilabs/easysearch-amd64:seatunnel";

    private static final String HOST = "e2e_easysearch";

    private static final int PORT = 9200;

    private static final long INDEX_REFRESH_TIMEOUT_SECONDS = 60L;

    private List<String> testDataset;

    private GenericContainer<?> easysearchServer;

    private EasysearchClient easysearchClient;

    private ReadonlyConfig easysearchConfig;

    private Catalog catalog;

    @BeforeEach
    @Override
    public void startUp() throws Exception {
        easysearchServer =
                new GenericContainer<>(EZS_DOCKER_IMAGE)
                        .withNetwork(NETWORK)
                        .withNetworkAliases(HOST)
                        .withExposedPorts(PORT)
                        .withPrivilegedMode(true)
                        .withEnv("cluster.routing.allocation.disk.threshold_enabled", "false")
                        .withStartupAttempts(5)
                        .withStartupTimeout(Duration.ofMinutes(5))
                        .withLogConsumer(
                                new Slf4jLogConsumer(
                                        DockerLoggerFactory.getLogger(EZS_DOCKER_IMAGE)));
        Startables.deepStart(Stream.of(easysearchServer)).join();
        log.info("Easysearch container started");
        // prepare test dataset
        testDataset = generateTestDataSet();
        // wait for easysearch fully start
        Awaitility.given()
                .ignoreExceptions()
                .atLeast(5L, TimeUnit.SECONDS)
                .pollDelay(5L, TimeUnit.SECONDS)
                .pollInterval(1L, TimeUnit.SECONDS)
                .atMost(120L, TimeUnit.SECONDS)
                .untilAsserted(this::initConnection);
    }

    private void initConnection() {
        String endpoint =
                String.format(
                        "https://%s:%d",
                        easysearchServer.getHost(), easysearchServer.getMappedPort(PORT));
        Map<String, Object> config = new HashMap<>();
        config.put("username", "admin");
        config.put("password", "admin");
        config.put("hosts", Lists.newArrayList(endpoint));
        config.put("tls_verify_certificate", false);
        config.put("tls_verify_hostname", false);

        easysearchConfig = ReadonlyConfig.fromMap(config);

        easysearchClient = EasysearchClient.createInstance(easysearchConfig);
        catalog = new EasysearchCatalog("easysearch", "default", easysearchConfig);
        catalog.open();
        createIndexDocs();
    }

    /** create a index,and bulk some documents */
    private void createIndexDocs() {
        StringBuilder requestBody = new StringBuilder();
        String indexHeader = "{\"index\":{\"_index\":\"st_index\"}}\n";
        for (int i = 0; i < testDataset.size(); i++) {
            String row = testDataset.get(i);
            requestBody.append(indexHeader);
            requestBody.append(row);
            requestBody.append("\n");
        }
        easysearchClient.bulk(requestBody.toString());
    }

    @TestTemplate
    public void testEasysearch(TestContainer container) throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/easysearch/easysearch_source_and_sink.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        List<String> expected = mapTestDatasetForDSL();
        Awaitility.given()
                .ignoreExceptions()
                .pollInterval(1L, TimeUnit.SECONDS)
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    (long) expected.size(),
                                    easysearchClient
                                            .getIndexDocsCount("st_index2")
                                            .get(0)
                                            .getDocsCount());
                            Assertions.assertIterableEquals(expected, readSinkData());
                        });
    }

    @TestTemplate
    public void testCompositeKeyEncodingAvoidsDocumentIdCollisions(TestContainer container)
            throws Exception {
        Container.ExecResult result =
                container.executeJob("/easysearch/easysearch_composite_key_encoding.conf");
        Assertions.assertEquals(0, result.getExitCode());

        Awaitility.given()
                .ignoreExceptions()
                .pollInterval(1L, TimeUnit.SECONDS)
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        2L,
                                        easysearchClient
                                                .getIndexDocsCount("st_id_encoding")
                                                .get(0)
                                                .getDocsCount()));
    }

    @TestTemplate
    public void testEasysearchWithSaveMode(TestContainer container)
            throws IOException, InterruptedException {
        // Test CREATE_SCHEMA_WHEN_NOT_EXIST mode
        Container.ExecResult execResult =
                container.executeJob("/easysearch/easysearch_source_and_sink_with_save_mode.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        // Verify the index was created with the correct schema.
        // Poll instead of a fixed sleep so a slow index creation or refresh
        // under CI load does not fail the test.
        String indexName = "st_index_save_mode";
        Awaitility.given()
                .ignoreExceptions()
                .pollInterval(1L, TimeUnit.SECONDS)
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        easysearchClient.getIndexDocsCount(indexName).isEmpty(),
                                        "Index should exist"));

        // Verify the data was written correctly
        // for DSL is: {"range":{"c_int":{"gte":10,"lte":20}}}
        Awaitility.given()
                .ignoreExceptions()
                .pollInterval(1L, TimeUnit.SECONDS)
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        mapTestDatasetForDSL(), readSinkDataFromIndex(indexName)));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "Checkpoint restore E2E runs on Zeta")
    public void testEasysearchCheckpointRestore(TestContainer container) throws Exception {
        Assumptions.assumeTrue(container.identifier() == TestContainerId.SEATUNNEL);

        int indexCount = 24;
        int docsPerIndex = 200;
        int totalDocs = indexCount * docsPerIndex;
        Set<Integer> expectedIds = new TreeSet<>();
        for (int idx = 0; idx < indexCount; idx++) {
            String sourceIndex = "st_ckpt_src_" + idx;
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
            easysearchClient.bulk(bulkBody.toString());
        }
        Awaitility.given()
                .ignoreExceptions()
                .pollInterval(1L, TimeUnit.SECONDS)
                .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            long docs =
                                    easysearchClient.getIndexDocsCount("st_ckpt_src_*").stream()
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
                                            "/easysearch/easysearch_checkpoint_restore.conf",
                                            jobId));
            Set<Integer> preCheckpointCompletedSplits = new TreeSet<>();
            Awaitility.given()
                    .ignoreExceptions()
                    .pollInterval(200L, TimeUnit.MILLISECONDS)
                    .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                if (container.getCompletedCheckpointCount(jobId) < 1L) {
                                    return false;
                                }
                                Set<Integer> finished =
                                        findFullyCommittedIndices(
                                                "st_ckpt_sink", indexCount, docsPerIndex);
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
            Awaitility.given()
                    .pollInterval(100L, TimeUnit.MILLISECONDS)
                    .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    container.getCompletedCheckpointCount(jobId)
                                            >= checkpointsAtCompletion + 1L);

            Container.ExecResult savepoint = container.savepointJob(jobId);
            Assertions.assertEquals(0, savepoint.getExitCode(), savepoint.getStderr());
            Container.ExecResult initialResult = initialRun.get(60L, TimeUnit.SECONDS);
            Assertions.assertEquals(0, initialResult.getExitCode(), initialResult.getStderr());

            int sentinelId = 999999;
            StringBuilder sentinelBulk = new StringBuilder();
            for (int completedIdx : preCheckpointCompletedSplits) {
                sentinelBulk
                        .append("{\"index\":{\"_index\":\"st_ckpt_src_")
                        .append(completedIdx)
                        .append("\"}}\n{\"c_int\":")
                        .append(sentinelId)
                        .append(",\"c_string\":\"sentinel_")
                        .append(completedIdx)
                        .append("\"}\n");
            }
            easysearchClient.bulk(sentinelBulk.toString());
            long expectedSourceDocsWithSentinels =
                    (long) totalDocs + preCheckpointCompletedSplits.size();
            Awaitility.given()
                    .ignoreExceptions()
                    .pollInterval(200L, TimeUnit.MILLISECONDS)
                    .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                long docs =
                                        easysearchClient.getIndexDocsCount("st_ckpt_src_*").stream()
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
                            "/easysearch/easysearch_checkpoint_restore.conf", jobId, restoreJobId);
            Assertions.assertEquals(0, restored.getExitCode(), restored.getStderr());
            String restoredLogs = container.getServerLogs().substring(logsBeforeRestore.length());
            Assertions.assertTrue(restoredLogs.contains("restore with CHECKPOINT"));
            Set<Integer> restoredSplitIndices =
                    assertUniqueSplitDeliveriesInRestoredAttempt(
                            restoredLogs, "st_ckpt_src_(\\d+)");
            Assertions.assertTrue(
                    Collections.disjoint(preCheckpointCompletedSplits, restoredSplitIndices),
                    "Completed splits "
                            + preCheckpointCompletedSplits
                            + " must not be re-assigned in restored attempt: "
                            + restoredSplitIndices);

            Awaitility.given()
                    .ignoreExceptions()
                    .pollInterval(1L, TimeUnit.SECONDS)
                    .atMost(INDEX_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Map<Integer, Integer> counts =
                                        readCheckpointSinkIdCounts("st_ckpt_sink");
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
        Map<String, Object> query = Collections.singletonMap("match_all", Collections.emptyMap());
        ScrollResult scrollResult =
                easysearchClient.searchByScroll(
                        indexName, Collections.singletonList("c_int"), query, "1m", 500);
        String scrollId = scrollResult.getScrollId();
        try {
            while (scrollResult.getDocs() != null && !scrollResult.getDocs().isEmpty()) {
                for (Map<String, Object> doc : scrollResult.getDocs()) {
                    counts.merge(Integer.valueOf(doc.get("c_int").toString()), 1, Integer::sum);
                }
                scrollResult = easysearchClient.searchWithScrollId(scrollId, "1m");
                scrollId = scrollResult.getScrollId();
            }
        } finally {
            if (scrollId != null && !scrollId.isEmpty()) {
                easysearchClient.clearScroll(scrollId);
            }
        }
        return counts;
    }

    private List<String> readSinkDataFromIndex(String indexName) {
        List<String> source =
                Lists.newArrayList(
                        "c_map",
                        "c_array",
                        "c_string",
                        "c_boolean",
                        "c_tinyint",
                        "c_smallint",
                        "c_int",
                        "c_bigint",
                        "c_float",
                        "c_double",
                        "c_decimal",
                        "c_bytes",
                        "c_date",
                        "c_timestamp");
        HashMap<String, Object> rangeParam = new HashMap<>();
        rangeParam.put("gte", 10);
        rangeParam.put("lte", 20);
        HashMap<String, Object> range = new HashMap<>();
        range.put("c_int", rangeParam);
        Map<String, Object> query = new HashMap<>();
        query.put("range", range);
        ScrollResult scrollResult =
                easysearchClient.searchByScroll(indexName, source, query, "1m", 1000);
        String scrollId = scrollResult.getScrollId();
        scrollResult
                .getDocs()
                .forEach(
                        x -> {
                            x.remove("_index");
                            x.remove("_type");
                            x.remove("_id");
                            // I don't know if converting the test cases in this way complies with
                            // the CI specification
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

        if (scrollId != null && !scrollId.isEmpty()) {
            boolean cleared = easysearchClient.clearScroll(scrollId);
            Assertions.assertTrue(cleared);
        }

        return docs;
    }

    @TestTemplate
    @Disabled("Easysearch catalog not yet realized, see EasysearchCatalogFactory.class")
    public void testCatalog(TestContainer container) {
        // always exist
        Exception exception =
                Assertions.assertThrows(
                        Exception.class,
                        () -> catalog.createDatabase(TablePath.of("", "st_index"), false));
        Assertions.assertTrue(
                exception instanceof DatabaseAlreadyExistException
                        || exception instanceof CatalogException);

        Assertions.assertDoesNotThrow(
                () -> catalog.createDatabase(TablePath.of("", "st_index"), true));

        // create
        Assertions.assertDoesNotThrow(
                () -> catalog.createTable(TablePath.of("", "tmp_index"), null, false));
        Assertions.assertDoesNotThrow(
                () -> catalog.dropDatabase(TablePath.of("", "tmp_index"), false));
        Exception tmpIndex =
                Assertions.assertThrows(
                        Exception.class,
                        () -> catalog.dropDatabase(TablePath.of("", "tmp_index"), false));
        Assertions.assertTrue(
                tmpIndex instanceof DatabaseNotExistException
                        || tmpIndex instanceof CatalogException);
    }

    private List<String> generateTestDataSet() throws JsonProcessingException {
        String[] fields =
                new String[] {
                    "c_map",
                    "c_array",
                    "c_string",
                    "c_boolean",
                    "c_tinyint",
                    "c_smallint",
                    "c_int",
                    "c_bigint",
                    "c_float",
                    "c_double",
                    "c_decimal",
                    "c_bytes",
                    "c_date",
                    "c_timestamp"
                };
        List<String> documents = new ArrayList<>();
        ObjectMapper objectMapper = new ObjectMapper();
        // 2^53 + 1 is not representable as a double, so the round trip only keeps it when the
        // native response reaches the BIGINT column through its integral node instead of a double.
        long bigintBoundary = 9007199254740993L;
        for (int i = 0; i < 100; i++) {
            Map<String, Object> doc = new HashMap<>();
            Object[] crow_values =
                    new Object[] {
                        Collections.singletonMap("crow_key", Short.parseShort(String.valueOf(i))),
                        new Byte[] {Byte.parseByte("1"), Byte.parseByte("2"), Byte.parseByte("3")},
                        "crow_string"
                    };
            Object[] values =
                    new Object[] {
                        Collections.singletonMap("key", Short.parseShort(String.valueOf(i))),
                        new Byte[] {Byte.parseByte("1"), Byte.parseByte("2"), Byte.parseByte("3")},
                        "string",
                        Boolean.FALSE,
                        Byte.parseByte("1"),
                        Short.parseShort("1"),
                        i,
                        i == 15 ? bigintBoundary : Long.parseLong("1"),
                        Float.parseFloat("1.1"),
                        Double.parseDouble("1.1"),
                        BigDecimal.valueOf(11, 1),
                        "test".getBytes(),
                        LocalDate.now().toString(),
                        System.currentTimeMillis()
                    };
            for (int j = 0; j < fields.length; j++) {
                doc.put(fields[j], values[j]);
            }
            documents.add(objectMapper.writeValueAsString(doc));
        }
        return documents;
    }

    private List<String> readSinkData() {
        List<String> source =
                Lists.newArrayList(
                        "c_map",
                        "c_array",
                        "c_string",
                        "c_boolean",
                        "c_tinyint",
                        "c_smallint",
                        "c_int",
                        "c_bigint",
                        "c_float",
                        "c_double",
                        "c_decimal",
                        "c_bytes",
                        "c_date",
                        "c_timestamp");
        HashMap<String, Object> rangeParam = new HashMap<>();
        rangeParam.put("gte", 10);
        rangeParam.put("lte", 20);
        HashMap<String, Object> range = new HashMap<>();
        range.put("c_int", rangeParam);
        Map<String, Object> query = new HashMap<>();
        query.put("range", range);
        ScrollResult scrollResult =
                easysearchClient.searchByScroll("st_index2", source, query, "1m", 1000);
        String scrollId = scrollResult.getScrollId();
        scrollResult
                .getDocs()
                .forEach(
                        x -> {
                            x.remove("_index");
                            x.remove("_type");
                            x.remove("_id");
                            // I don’t know if converting the test cases in this way complies with
                            // the CI specification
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

        if (scrollId != null && !scrollId.isEmpty()) {
            boolean cleared = easysearchClient.clearScroll(scrollId);
            Assertions.assertTrue(cleared);
        }

        return docs;
    }

    private List<String> mapTestDatasetForDSL() {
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

    @AfterEach
    @Override
    public void tearDown() {
        if (Objects.nonNull(easysearchClient)) {
            easysearchClient.close();
        }
        if (Objects.nonNull(catalog)) {
            catalog.close();
        }
        easysearchServer.close();
    }
}
