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

package org.apache.seatunnel.e2e.connector.rocketmq;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.seatunnel.shade.com.google.common.collect.Lists;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.utils.RetryUtils;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.common.RocketMqAdminUtil;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.common.RocketMqBaseConfiguration;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.common.SchemaFormat;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.exception.RocketMqConnectorException;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.serialize.DefaultSeaTunnelRowSerializer;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.source.RocketMqSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.source.RocketMqSourceReader;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.source.RocketMqSourceSplit;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.engine.common.Constant;

import org.apache.rocketmq.client.consumer.DefaultLitePullConsumer;
import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.admin.TopicOffset;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.common.topic.TopicValidator;
import org.apache.rocketmq.remoting.exception.RemotingException;
import org.apache.rocketmq.remoting.protocol.LanguageCode;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.HostPortWaitStrategy;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.DockerLoggerFactory;

import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Slf4j
public class RocketMqIT extends TestSuiteBase implements TestResource {

    /**
     * Rows each of the three fake-source sink jobs writes, asserted after the sink completes.
     *
     * <p>Must stay in sync with {@code row.num = 10} in rocketmq-sink_fake_to_rocketmq.conf,
     * rocketmq-text-sink_fake_to_rocketmq.conf and rocketmq-sink_fake_to_rocketmq_message_tag.conf.
     * The visibility wait and the count assertion both read it, so changing one without the other
     * would make the wait pass early or never finish.
     */
    private static final int EXPECTED_SINK_ROWS = 10;

    private static final String IMAGE = "apache/rocketmq:4.9.4";
    private static final String ROCKETMQ_GROUP = "SeaTunnel-rocketmq-group";
    private static final String HOST = "rocketmq-e2e";
    private static final SchemaFormat DEFAULT_FORMAT = SchemaFormat.JSON;
    private static final String DEFAULT_FIELD_DELIMITER = ",";
    private static final SeaTunnelRowType SEATUNNEL_ROW_TYPE =
            new SeaTunnelRowType(
                    new String[] {
                        "id",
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
                    },
                    new SeaTunnelDataType[] {
                        BasicType.LONG_TYPE,
                        new MapType(BasicType.STRING_TYPE, BasicType.SHORT_TYPE),
                        ArrayType.BYTE_ARRAY_TYPE,
                        BasicType.STRING_TYPE,
                        BasicType.BOOLEAN_TYPE,
                        BasicType.BYTE_TYPE,
                        BasicType.SHORT_TYPE,
                        BasicType.INT_TYPE,
                        BasicType.LONG_TYPE,
                        BasicType.FLOAT_TYPE,
                        BasicType.DOUBLE_TYPE,
                        new DecimalType(2, 1),
                        PrimitiveByteArrayType.INSTANCE,
                        LocalTimeType.LOCAL_DATE_TYPE,
                        LocalTimeType.LOCAL_DATE_TIME_TYPE
                    });
    private RocketMqContainer rocketMqContainer;
    private DefaultMQProducer producer;

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        this.rocketMqContainer =
                new RocketMqContainer(DockerImageName.parse(IMAGE))
                        .withNetwork(NETWORK)
                        .withNetworkAliases(HOST)
                        .withLogConsumer(new Slf4jLogConsumer(DockerLoggerFactory.getLogger(IMAGE)))
                        .waitingFor(
                                new HostPortWaitStrategy()
                                        .withStartupTimeout(Duration.ofMinutes(2)));
        rocketMqContainer.start();
        log.info("RocketMq container started");
        initProducer();
        log.info("Write 100 records to topic test_topic_source");
        DefaultSeaTunnelRowSerializer serializer =
                new DefaultSeaTunnelRowSerializer(
                        "test_topic_source",
                        null,
                        SEATUNNEL_ROW_TYPE,
                        DEFAULT_FORMAT,
                        DEFAULT_FIELD_DELIMITER);
        generateTestData(row -> serializer.serializeRow(row), "test_topic_source", 0, 100);
    }

    @SneakyThrows
    private void initProducer() {
        this.producer = new DefaultMQProducer();
        this.producer.setNamesrvAddr(rocketMqContainer.getNameSrvAddr());
        this.producer.setInstanceName(UUID.randomUUID().toString());
        this.producer.setProducerGroup(ROCKETMQ_GROUP);
        this.producer.setLanguage(LanguageCode.JAVA);
        this.producer.setSendMsgTimeout(15000);
        this.producer.start();
    }

    @AfterAll
    @Override
    public void tearDown() throws Exception {
        if (this.producer != null) {
            this.producer.shutdown();
        }
        if (this.rocketMqContainer != null) {
            this.rocketMqContainer.close();
        }
    }

    @TestTemplate
    public void testSinkRocketMq(TestContainer container) throws IOException, InterruptedException {
        final String topicName = "test_topic_" + uniqueTestSuffix();
        waitForTopicRoute(topicName);

        Container.ExecResult execResult =
                container.executeJob(
                        "/rocketmq-sink_fake_to_rocketmq.conf",
                        Arrays.asList("sinkTopic=" + topicName));
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        awaitSinkRowsVisible(topicName);

        Map<String, RocketMqConsumerMessage> data = getRocketMqConsumerData(topicName);
        ObjectMapper objectMapper = new ObjectMapper();
        String key = data.keySet().iterator().next();
        ObjectNode objectNode = objectMapper.readValue(key, ObjectNode.class);
        Assertions.assertTrue(objectNode.has("c_map"));
        Assertions.assertTrue(objectNode.has("c_string"));
        Assertions.assertEquals(EXPECTED_SINK_ROWS, data.size());
    }

    @TestTemplate
    public void testTextFormatSinkRocketMq(TestContainer container)
            throws IOException, InterruptedException {
        final String topicName = "test_text_topic_" + uniqueTestSuffix();
        waitForTopicRoute(topicName);

        Container.ExecResult execResult =
                container.executeJob(
                        "/rocketmq-text-sink_fake_to_rocketmq.conf",
                        Arrays.asList("sinkTopic=" + topicName));
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        awaitSinkRowsVisible(topicName);

        Map<String, RocketMqConsumerMessage> data = getRocketMqConsumerData(topicName);
        Assertions.assertEquals(EXPECTED_SINK_ROWS, data.size());
    }

    @TestTemplate
    public void testAsyncSinkRocketMq(TestContainer container)
            throws IOException, InterruptedException {
        final String topicName = "test_async_topic_" + uniqueTestSuffix();
        waitForTopicRoute(topicName);

        // The client rejects messages above max.message.size in its asynchronous callback
        Container.ExecResult rejected =
                container.executeJob(
                        "/rocketmq-async-sink_fake_to_rocketmq.conf",
                        Arrays.asList("sinkTopic=" + topicName, "maxMessageSize=1"));
        Assertions.assertNotEquals(0, rejected.getExitCode());
        Assertions.assertEquals(0, getTopicMaxOffset(topicName));

        Container.ExecResult accepted =
                container.executeJob(
                        "/rocketmq-async-sink_fake_to_rocketmq.conf",
                        Arrays.asList("sinkTopic=" + topicName, "maxMessageSize=4194304"));
        Assertions.assertEquals(0, accepted.getExitCode(), accepted.getStderr());
        awaitSinkRowsVisible(topicName);
        Assertions.assertEquals(EXPECTED_SINK_ROWS, getTopicMaxOffset(topicName));
    }

    @TestTemplate
    public void testBatchSourceReadsMoreThanOnePull(TestContainer container) throws Exception {
        String suffix = uniqueTestSuffix();
        String topic = "test_batch_paged_" + suffix;
        waitForTopicRoute(topic);
        MessageQueue queue = new MessageQueue(topic, RocketMqContainer.BROKER_NAME, 0);
        for (int id = 0; id < 35; id++) {
            producer.send(
                    new Message(topic, Integer.toString(id).getBytes(StandardCharsets.UTF_8)),
                    queue);
        }

        Container.ExecResult result =
                container.executeJob(
                        "/rocketmq-source_batch_paged.conf",
                        Arrays.asList(
                                "sourceTopic=" + topic, "consumerGroup=batch-paged-" + suffix));
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
    }

    @Test
    @Timeout(60)
    public void testBatchSourceRejectsUnavailableTail() throws Exception {
        String suffix = uniqueTestSuffix();
        String topic = "test_batch_lost_tail_" + suffix;
        waitForTopicRoute(topic);
        MessageQueue queue = new MessageQueue(topic, RocketMqContainer.BROKER_NAME, 0);
        producer.send(new Message(topic, new byte[] {'7'}), queue);
        long maxOffset = awaitTopicMaxOffset(topic, 1, Duration.ofSeconds(15));
        Assertions.assertEquals(1, maxOffset);

        RocketMqSourceConfig config =
                new RocketMqSourceConfig(
                        ReadonlyConfig.fromMap(
                                Map.of(
                                        "name.srv.addr",
                                        rocketMqContainer.getNameSrvAddr(),
                                        "consumer.group",
                                        "batch-lost-" + suffix,
                                        "topics",
                                        topic,
                                        "format",
                                        "text",
                                        "schema",
                                        Map.of("fields", Map.of("id", "int")))));
        SourceReader.Context context = mock(SourceReader.Context.class);
        when(context.getBoundedness()).thenReturn(Boundedness.BOUNDED);
        List<Integer> ids = new ArrayList<>();
        Collector<SeaTunnelRow> output =
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow row) {
                        ids.add((Integer) row.getField(0));
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return this;
                    }
                };

        try (RocketMqSourceReader reader =
                new RocketMqSourceReader(config.getMetadata(), config.getTopicConfigs(), context)) {
            // Restore a startup bound beyond the live tail without changing broker files.
            reader.addSplits(List.of(new RocketMqSourceSplit(queue, 0, maxOffset + 1)));
            reader.handleNoMoreSplits();
            RocketMqConnectorException failure =
                    Assertions.assertThrows(
                            RocketMqConnectorException.class,
                            () -> {
                                for (int i = 0; i < 5; i++) {
                                    reader.pollNext(output);
                                }
                            });
            Assertions.assertTrue(failure.getMessage().contains(queue.toString()));
            Assertions.assertTrue(failure.getMessage().contains("needs offsets [1, 2)"));
            Assertions.assertEquals(List.of(7), ids);
            Assertions.assertEquals(1L, reader.snapshotState(1).get(0).getStartOffset());
            verify(context, never()).signalNoMoreElement();
        }
    }

    @TestTemplate
    @Timeout(240)
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "Exercises Zeta's checkpoint handoff")
    public void testCheckpointCommitsBeforeTheFirstPageDrains(TestContainer container)
            throws Exception {
        String suffix = uniqueTestSuffix();
        String topic = "test_checkpoint_in_page_" + suffix;
        String consumerGroup = "checkpoint-in-page-" + suffix;
        String jobId = Long.toString(System.currentTimeMillis());
        int pageSize = 20;
        waitForTopicRoute(topic);
        MessageQueue queue = new MessageQueue(topic, RocketMqContainer.BROKER_NAME, 0);
        for (int id = 0; id < pageSize; id++) {
            producer.send(
                    new Message(topic, Integer.toString(id).getBytes(StandardCharsets.UTF_8)),
                    queue);
        }
        Assertions.assertEquals(
                pageSize, awaitTopicMaxOffset(topic, pageSize, Duration.ofSeconds(15)));
        verifyFirstNativePage(queue, suffix, pageSize);

        CompletableFuture<Container.ExecResult> job =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/rocketmq-source_checkpoint_mid_page.conf",
                                        jobId,
                                        new String[] {
                                            "sourceTopic=" + topic, "consumerGroup=" + consumerGroup
                                        });
                            } catch (Exception e) {
                                throw new CompletionException(e);
                            }
                        });
        RocketMqBaseConfiguration config = newConfiguration();
        config.setGroupId(consumerGroup);
        try {
            Awaitility.await()
                    .ignoreException(MQClientException.class)
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertFalse(job.isDone(), "Streaming job stopped early");
                                long offset = readCommittedOffset(config, queue);
                                Assertions.assertTrue(offset > 0, "No positive checkpoint offset");
                                Assertions.assertTrue(
                                        offset < pageSize,
                                        "The first committed offset observed was " + offset);
                            });
        } finally {
            if (!job.isDone()) {
                container.cancelJob(jobId);
            }
            job.get(130, TimeUnit.SECONDS);
        }
    }

    private void verifyFirstNativePage(MessageQueue queue, String suffix, int pageSize)
            throws MQClientException {
        RocketMqBaseConfiguration config = newConfiguration();
        config.setGroupId("checkpoint-probe-" + suffix);
        config.setBatchSize(pageSize);
        DefaultLitePullConsumer observer =
                RocketMqAdminUtil.initDefaultLitePullConsumer(config, false);
        try {
            observer.start();
            observer.assign(List.of(queue));
            observer.seek(queue, 0);
            // Confirm the broker serves the seeded queue as one page with the connector's client.
            List<MessageExt> firstPage = observer.poll(5000);
            Assertions.assertEquals(pageSize, firstPage.size());
            Assertions.assertEquals(0L, firstPage.get(0).getQueueOffset());
            Assertions.assertEquals(pageSize - 1, firstPage.get(pageSize - 1).getQueueOffset());
        } finally {
            observer.shutdown();
        }
    }

    private long readCommittedOffset(RocketMqBaseConfiguration config, MessageQueue queue)
            throws MQClientException {
        // A fresh unassigned observer avoids the committed-offset cache in LitePull.
        DefaultLitePullConsumer observer =
                RocketMqAdminUtil.initDefaultLitePullConsumer(config, false);
        try {
            observer.start();
            return observer.committed(queue);
        } finally {
            observer.shutdown();
        }
    }

    @TestTemplate
    public void testSourceRocketMqTextTagToConsole(TestContainer container)
            throws IOException, InterruptedException {
        final String uniqueSuffix = uniqueTestSuffix();
        final String topic = "test_topic_text_tag_" + uniqueSuffix;
        final String consumerGroup = "SeaTunnel-Consumer-Group-" + uniqueSuffix;
        String tag = "tag_test";

        DefaultSeaTunnelRowSerializer serializer =
                new DefaultSeaTunnelRowSerializer(
                        topic, tag, SEATUNNEL_ROW_TYPE, SchemaFormat.TEXT, DEFAULT_FIELD_DELIMITER);
        generateTestData(serializer::serializeRow, topic, 0, 32);
        Container.ExecResult execResult =
                container.executeJob(
                        "/rocketmq-source_text_tag_to_console.conf",
                        Arrays.asList("sourceTopic=" + topic, "consumerGroup=" + consumerGroup));
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testSourceRocketMqTextErrorTagToConsole(TestContainer container)
            throws IOException, InterruptedException {
        final String uniqueSuffix = uniqueTestSuffix();
        final String topic = "test_topic_text_error_tag_" + uniqueSuffix;
        final String consumerGroup = "SeaTunnel-Consumer-Group-" + uniqueSuffix;
        String tag = "test_error_tag";

        DefaultSeaTunnelRowSerializer serializer =
                new DefaultSeaTunnelRowSerializer(
                        topic, tag, SEATUNNEL_ROW_TYPE, SchemaFormat.TEXT, DEFAULT_FIELD_DELIMITER);
        generateTestData(serializer::serializeRow, topic, 0, 32);
        Container.ExecResult execResult =
                container.executeJob(
                        "/rocketmq-source_text_error_tag_to_console.conf",
                        Arrays.asList("sourceTopic=" + topic, "consumerGroup=" + consumerGroup));
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testSourceRocketMqTextToConsole(TestContainer container)
            throws IOException, InterruptedException {
        DefaultSeaTunnelRowSerializer serializer =
                new DefaultSeaTunnelRowSerializer(
                        "test_topic_text",
                        null,
                        SEATUNNEL_ROW_TYPE,
                        SchemaFormat.TEXT,
                        DEFAULT_FIELD_DELIMITER);
        generateTestData(row -> serializer.serializeRow(row), "test_topic_text", 0, 100);
        Container.ExecResult execResult =
                container.executeJob("/rocketmq-source_text_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "flink and spark won't commit offset when batch job finished")
    public void testSourceRocketMqTextToConsoleWithOffsetCheck(TestContainer container)
            throws IOException, InterruptedException {
        String suffix = uniqueTestSuffix();
        String topic = "test_topic_text_offset_check_" + suffix;
        String consumerGroup = "offset-check-" + suffix;
        DefaultSeaTunnelRowSerializer serializer =
                new DefaultSeaTunnelRowSerializer(
                        topic,
                        null,
                        SEATUNNEL_ROW_TYPE,
                        SchemaFormat.TEXT,
                        DEFAULT_FIELD_DELIMITER);
        // The producer seeds only queue 0; sibling queues have no messages to commit.
        int rows = 10;
        generateTestData(serializer::serializeRow, topic, 0, rows);
        Assertions.assertEquals(rows, awaitTopicMaxOffset(topic, rows, Duration.ofMinutes(1)));
        Map<MessageQueue, TopicOffset> seededOffsets =
                RocketMqAdminUtil.flatOffsetTopics(
                        newConfiguration(), Collections.singletonList(topic));
        Assertions.assertEquals(RocketMqContainer.DEFAULT_TOPIC_QUEUE_NUMS, seededOffsets.size());
        Assertions.assertEquals(
                rows, seededOffsets.values().stream().mapToLong(TopicOffset::getMaxOffset).sum());
        Assertions.assertTrue(
                seededOffsets.values().stream().anyMatch(offset -> offset.getMaxOffset() == 0),
                "The topic should have an empty sibling queue");

        Container.ExecResult execResult =
                container.executeJob(
                        "/rocketmq-source_tex_with_offset_check.conf",
                        Arrays.asList("sourceTopic=" + topic, "consumerGroup=" + consumerGroup));
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
        checkCommittedOffsets(consumerGroup, seededOffsets);
    }

    @TestTemplate
    public void testSourceRocketMqJsonToConsole(TestContainer container)
            throws IOException, InterruptedException {
        DefaultSeaTunnelRowSerializer serializer =
                new DefaultSeaTunnelRowSerializer(
                        "test_topic_json",
                        null,
                        SEATUNNEL_ROW_TYPE,
                        DEFAULT_FORMAT,
                        DEFAULT_FIELD_DELIMITER);
        generateTestData(row -> serializer.serializeRow(row), "test_topic_json", 0, 100);
        Container.ExecResult execResult =
                container.executeJob("/rocketmq-source_json_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "The multi-catalog does not currently support the Spark Flink engine")
    @TestTemplate
    public void testSourceRocketMqMultiTableToAssert(TestContainer container)
            throws IOException, InterruptedException {
        String topicA = "test_topic_multi_a";
        String topicB = "test_topic_multi_b";

        // topicA: 5 messages without tag (ids 0-4).
        // The conf sets global start.mode=CONSUME_FROM_LAST_OFFSET but overrides topicA to
        // CONSUME_FROM_FIRST_OFFSET, so all 5 pre-written messages must be consumed.
        DefaultSeaTunnelRowSerializer serializerA =
                new DefaultSeaTunnelRowSerializer(
                        topicA, null, SEATUNNEL_ROW_TYPE, DEFAULT_FORMAT, DEFAULT_FIELD_DELIMITER);
        generateTestData(serializerA::serializeRow, topicA, 0, 5);

        // topicB: 3 messages with "tag_b" (ids 100-102) + 4 messages with "other_tag" (ids
        // 103-106).
        // The conf overrides topicB to CONSUME_FROM_FIRST_OFFSET and filters by tags="tag_b",
        // so exactly 3 messages must be consumed; other_tag messages are dropped.
        DefaultSeaTunnelRowSerializer serializerB =
                new DefaultSeaTunnelRowSerializer(
                        topicB,
                        "tag_b",
                        SEATUNNEL_ROW_TYPE,
                        DEFAULT_FORMAT,
                        DEFAULT_FIELD_DELIMITER);
        DefaultSeaTunnelRowSerializer serializerBOther =
                new DefaultSeaTunnelRowSerializer(
                        topicB,
                        "other_tag",
                        SEATUNNEL_ROW_TYPE,
                        DEFAULT_FORMAT,
                        DEFAULT_FIELD_DELIMITER);
        generateTestData(serializerB::serializeRow, topicB, 100, 103);
        generateTestData(serializerBOther::serializeRow, topicB, 103, 107);

        Container.ExecResult execResult =
                container.executeJob("/multiTableIT/rocketmq_multi_source_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testRocketMqLatestToConsole(TestContainer container)
            throws IOException, InterruptedException {
        waitForTopicRoute("test_topic_source");

        Container.ExecResult execResult =
                container.executeJob("/rocketmq/rocketmq_source_latest_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testRocketMqEarliestToConsole(TestContainer container)
            throws IOException, InterruptedException {
        waitForTopicRoute("test_topic_source");

        Container.ExecResult execResult =
                container.executeJob("/rocketmq/rocketmq_source_earliest_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testRocketMqSpecificOffsetsToConsole(TestContainer container)
            throws IOException, InterruptedException {
        waitForTopicRoute("test_topic_source");

        Container.ExecResult execResult =
                container.executeJob("/rocketmq/rocketmq_source_specific_offsets_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testRocketMqTimestampToConsole(TestContainer container)
            throws IOException, InterruptedException {
        waitForTopicRoute("test_topic_source");

        Container.ExecResult execResult =
                container.executeJob("/rocketmq/rocketmq_source_timestamp_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testSourceRocketMqStartConfig(TestContainer container)
            throws IOException, InterruptedException {
        final String topicName = "test_topic_group_" + uniqueTestSuffix();
        final String consumerGroup = "SeaTunnel-Consumer-Group-" + uniqueTestSuffix();

        DefaultSeaTunnelRowSerializer serializer =
                new DefaultSeaTunnelRowSerializer(
                        topicName,
                        null,
                        SEATUNNEL_ROW_TYPE,
                        DEFAULT_FORMAT,
                        DEFAULT_FIELD_DELIMITER);
        generateTestData(row -> serializer.serializeRow(row), topicName, 100, 150);
        executeRocketMqGroupOffsetsToConsole(container, topicName, consumerGroup);
    }

    @TestTemplate
    public void testSinkRocketMqMessageTag(TestContainer container)
            throws IOException, InterruptedException {
        final String topicName = "test_topic_message_tag_" + uniqueTestSuffix();
        // Warm the route before the job, not after. With the previous fixed topic a later
        // template invocation always found the topic already created; a per-invocation topic
        // does not exist yet, so the sink would otherwise depend on broker auto-creation
        // racing the name server, which is the "No topic route info in name server" failure
        // this file has hit before.
        waitForTopicRoute(topicName);

        Container.ExecResult execResult =
                container.executeJob(
                        "/rocketmq-sink_fake_to_rocketmq_message_tag.conf",
                        Arrays.asList("sinkTopic=" + topicName));
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        String tag = "test_tag";

        awaitSinkRowsVisible(topicName);

        Map<String, RocketMqConsumerMessage> data = getRocketMqConsumerData(topicName);
        ObjectMapper objectMapper = new ObjectMapper();
        String key = data.keySet().iterator().next();
        ObjectNode objectNode = objectMapper.readValue(key, ObjectNode.class);
        Assertions.assertTrue(objectNode.has("c_map"));
        Assertions.assertTrue(objectNode.has("c_string"));
        Assertions.assertEquals(EXPECTED_SINK_ROWS, data.size());
        Assertions.assertEquals(tag, data.get(key).getTag());
    }

    /**
     * Uses isolated topic and consumer-group names so template invocations cannot share offsets.
     */
    private void executeRocketMqGroupOffsetsToConsole(
            TestContainer container, String topicName, String consumerGroup)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob(
                        "/rocketmq/rocketmq_source_group_offset_to_console.conf",
                        Arrays.asList(
                                "sourceTopic=" + topicName, "consumerGroup=" + consumerGroup));
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @SneakyThrows
    private void generateTestData(
            ProducerRecordConverter converter, String topic, int start, int end) {
        // These records are written with producer.send(Message, MessageQueue), which addresses a
        // queue directly and so bypasses the route resolution a plain send(Message) would do.
        // Establish and confirm the route first, otherwise the send fails with MQClientException
        // "No topic route info in name server". Every caller needs this, not just the topic
        // prepared in startUp().
        waitForTopicRoute(topic);
        for (int i = start; i < end; i++) {
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                Long.valueOf(i),
                                Collections.singletonMap("key", Short.parseShort("1")),
                                new Byte[] {Byte.parseByte("1")},
                                "string",
                                Boolean.FALSE,
                                Byte.parseByte("1"),
                                Short.parseShort("1"),
                                Integer.parseInt("1"),
                                Long.parseLong("1"),
                                Float.parseFloat("1.1"),
                                Double.parseDouble("1.1"),
                                BigDecimal.valueOf(11, 1),
                                "test".getBytes(),
                                LocalDate.now(),
                                LocalDateTime.now()
                            });
            Message message = converter.convert(row);
            producer.send(message, new MessageQueue(topic, RocketMqContainer.BROKER_NAME, 0));
        }
    }

    /**
     * Waits for the name server to expose a topic route to the producer.
     *
     * @param topic topic used by the next job submission or restored job
     */
    private void waitForTopicRoute(String topic) {
        Awaitility.await()
                .ignoreExceptions()
                .atMost(1, TimeUnit.MINUTES)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            producer.createTopic(
                                    TopicValidator.AUTO_CREATE_TOPIC_KEY_TOPIC,
                                    topic,
                                    RocketMqContainer.DEFAULT_TOPIC_QUEUE_NUMS);
                            Assertions.assertFalse(
                                    producer.fetchPublishMessageQueues(topic).isEmpty(),
                                    "Topic route is not ready: " + topic);
                            // The producer above may answer from its own route cache, primed by
                            // createTopic() against the broker, before the name server has
                            // published the route. The connector resolves routes through a
                            // fresh admin client (RocketMqAdminUtil#offsetTopics ->
                            // examineTopicStats), which is exactly what failed with
                            // "No topic route info in name server" in CI, so require the route
                            // to be visible on that path too before returning.
                            Assertions.assertFalse(
                                    RocketMqAdminUtil.offsetTopics(
                                                    newConfiguration(),
                                                    Collections.singletonList(topic))
                                            .get(0)
                                            .isEmpty(),
                                    "Topic route is not visible in the name server: " + topic);
                        });
    }

    private Map<String, RocketMqConsumerMessage> getRocketMqConsumerData(String topicName) {
        Map<String, RocketMqConsumerMessage> data = new HashMap<>();
        Map<MessageQueue, Long> consumedOffsets = new HashMap<>();
        DefaultLitePullConsumer consumer = null;
        try {
            consumer = RocketMqAdminUtil.initDefaultLitePullConsumer(newConfiguration(), false);
            consumer.start();
            // assign
            Map<MessageQueue, TopicOffset> queueOffsets =
                    RetryUtils.retryWithException(
                            () -> {
                                return RocketMqAdminUtil.offsetTopics(
                                                newConfiguration(), Lists.newArrayList(topicName))
                                        .get(0);
                            },
                            new RetryUtils.RetryMaterial(
                                    Constant.OPERATION_RETRY_TIME,
                                    false,
                                    exception -> exception instanceof RocketMqConnectorException,
                                    Constant.OPERATION_RETRY_SLEEP));
            consumer.assign(queueOffsets.keySet());
            // seek to offset. Retry-wrapped like the offsetTopics lookup above, since both read
            // broker metadata that can be briefly unavailable. currentOffsets raises
            // RocketMqConnectorException when the lookup itself fails, and returns an empty map
            // only when the group has legitimately committed nothing, so matching that exception
            // here retries transient metadata failures without masking a genuine cold start. The
            // empty-map case is what the getMinOffset() fallback below covers.
            // shouldThrowException is true here, unlike the lookup above, because RetryUtils
            // returns null once retries are exhausted when it is false, and a null map would
            // surface as a bare NPE on the next line with the real cause discarded.
            Map<MessageQueue, Long> currentOffsets =
                    RetryUtils.retryWithException(
                            () ->
                                    RocketMqAdminUtil.currentOffsets(
                                            newConfiguration(),
                                            Lists.newArrayList(topicName),
                                            queueOffsets.keySet()),
                            new RetryUtils.RetryMaterial(
                                    Constant.OPERATION_RETRY_TIME,
                                    true,
                                    exception -> exception instanceof RocketMqConnectorException,
                                    Constant.OPERATION_RETRY_SLEEP));
            for (MessageQueue mq : queueOffsets.keySet()) {
                long currentOffset =
                        currentOffsets.containsKey(mq)
                                ? currentOffsets.get(mq)
                                : queueOffsets.get(mq).getMinOffset();
                consumer.seek(mq, currentOffset);
            }
            while (true) {
                List<MessageExt> messages = consumer.poll(5000);
                if (messages.isEmpty()) {
                    break;
                }
                for (MessageExt message : messages) {
                    MessageQueue messageQueue =
                            new MessageQueue(
                                    message.getTopic(),
                                    message.getBrokerName(),
                                    message.getQueueId());
                    RocketMqConsumerMessage consumerMessage =
                            new RocketMqConsumerMessage(
                                    new String(message.getBody(), StandardCharsets.UTF_8),
                                    message.getTags());
                    data.put(message.getKeys(), consumerMessage);
                    consumedOffsets.merge(messageQueue, message.getQueueOffset(), Math::max);
                    consumer.getOffsetStore()
                            .updateConsumeOffsetToBroker(
                                    messageQueue, message.getQueueOffset(), false);
                }
                consumer.commitSync();
            }
            log.info("Consumer {} data total {}", topicName, data.size());
        } catch (Exception ex) {
            throw new RuntimeException(ex);
        } finally {
            if (consumer != null) {
                consumer.shutdown();
            }
        }
        waitConsumedOffsetsSynced(topicName, consumedOffsets);
        return data;
    }

    private void waitConsumedOffsetsSynced(
            String topicName, Map<MessageQueue, Long> consumedOffsets) {
        if (consumedOffsets.isEmpty()) {
            return;
        }
        // consumedOffsets now spans up to DEFAULT_TOPIC_QUEUE_NUMS (4) queues instead of the
        // single queue this topic previously had, so broker-side offset-commit visibility for
        // every queue must converge within the window, not just one. Seen to exceed the previous
        // 30s ceiling under real CI load (fork run 33729027165, job
        // "rocketmq-connector-it (8, ubuntu-latest)": ConditionTimeoutException on this exact
        // assertion), even though the sibling JDK 11 leg of the same run passed cleanly.
        Awaitility.await()
                .ignoreExceptions()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Map<MessageQueue, Long> currentOffsets =
                                    RocketMqAdminUtil.currentOffsets(
                                            newConfiguration(),
                                            Lists.newArrayList(topicName),
                                            consumedOffsets.keySet());
                            for (Map.Entry<MessageQueue, Long> consumedOffset :
                                    consumedOffsets.entrySet()) {
                                Long currentOffset = currentOffsets.get(consumedOffset.getKey());
                                Assertions.assertNotNull(
                                        currentOffset,
                                        "Consume offset should be visible for "
                                                + consumedOffset.getKey());
                                Assertions.assertTrue(
                                        currentOffset >= consumedOffset.getValue(),
                                        "Consume offset should be synced to broker, currentOffset="
                                                + currentOffset
                                                + ", consumedOffset="
                                                + consumedOffset.getValue());
                            }
                        });
    }

    private void checkCommittedOffsets(
            String consumerGroup, Map<MessageQueue, TopicOffset> expectedOffsets) {
        RocketMqBaseConfiguration config = newConfiguration();
        config.setGroupId(consumerGroup);
        // Query each queue directly. The admin stats API relies on the group's retry topic,
        // which a bounded LitePull assignment need not create.
        Awaitility.await()
                .ignoreException(MQClientException.class)
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            // committed() caches successful reads, so each retry uses a fresh
                            // observer with no assignments and automatic commits disabled.
                            DefaultLitePullConsumer observer =
                                    RocketMqAdminUtil.initDefaultLitePullConsumer(config, false);
                            try {
                                observer.start();
                                for (Map.Entry<MessageQueue, TopicOffset> entry :
                                        expectedOffsets.entrySet()) {
                                    long maxOffset = entry.getValue().getMaxOffset();
                                    long committedOffset = observer.committed(entry.getKey());
                                    if (maxOffset == 0 && committedOffset == -1) {
                                        continue; // The broker has no offset for an unused queue.
                                    }
                                    Assertions.assertEquals(
                                            maxOffset,
                                            committedOffset,
                                            "Wrong committed offset for " + entry.getKey());
                                }
                            } finally {
                                observer.shutdown();
                            }
                        });
    }

    public RocketMqBaseConfiguration newConfiguration() {
        return RocketMqBaseConfiguration.newBuilder()
                .groupId(ROCKETMQ_GROUP)
                .aclEnable(false)
                .namesrvAddr(rocketMqContainer.getNameSrvAddr())
                .batchSize(10)
                .build();
    }

    interface ProducerRecordConverter {
        Message convert(SeaTunnelRow row);
    }

    // ------------------------------ restore --------------------------------

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "Currently SPARK and FLINK do not support restore")
    public void testSourceRocketMqRestore(TestContainer container)
            throws IOException, InterruptedException, MQBrokerException, RemotingException,
                    MQClientException, ExecutionException {

        final String uniqueSuffix = uniqueTestSuffix();
        final String sourceTopic = "test_topic_restore_" + uniqueSuffix;
        final String sinkTopic = "test_topic_restore_output_" + uniqueSuffix;
        final String consumerGroup = "restore_consumer_group_" + uniqueSuffix;
        final String payload = "Seatunnel RocketMQ Restore Test Data";
        final String jobId = "20260416";
        final String[] restoreVariables =
                new String[] {
                    "sourceTopic=" + sourceTopic,
                    "sinkTopic=" + sinkTopic,
                    "consumerGroup=" + consumerGroup
                };

        waitForTopicRoute(sourceTopic);
        for (int i = 0; i < 20; i++) {
            Message msg = new Message(sourceTopic, (payload + "_initial_" + i).getBytes());
            producer.send(msg, new MessageQueue(sourceTopic, RocketMqContainer.BROKER_NAME, 0));
        }

        long srcEndBeforeStart = getTopicMaxOffset(sourceTopic);
        log.info("[Restore] srcEndBeforeStart={}, sourceTopic={}", srcEndBeforeStart, sourceTopic);

        CompletableFuture<Container.ExecResult> firstJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/rocketmq/rocketmq_source_restore.conf",
                                        jobId,
                                        restoreVariables);
                            } catch (Exception e) {
                                log.error("First job execution exception", e);
                                throw new RuntimeException(e);
                            }
                        });

        Awaitility.await()
                .pollDelay(5, TimeUnit.SECONDS)
                .atMost(1, TimeUnit.MINUTES)
                .until(() -> true);

        // Direct queue sends again, so the route has to be confirmed here too rather than
        // relying on the wait before the initial batch.
        waitForTopicRoute(sourceTopic);
        for (int i = 0; i < 10; i++) {
            Message msg = new Message(sourceTopic, (payload + "_additional_" + i).getBytes());
            producer.send(msg, new MessageQueue(sourceTopic, RocketMqContainer.BROKER_NAME, 0));
        }

        final long expectedSinkAfterFirstRun = srcEndBeforeStart + 10;
        log.info(
                "[Restore] expectedSinkAfterFirstRun={}, waiting for sinkTopic={}",
                expectedSinkAfterFirstRun,
                sinkTopic);
        Awaitility.await()
                .pollInterval(5, TimeUnit.SECONDS)
                .atMost(3, TimeUnit.MINUTES)
                .until(
                        () -> {
                            long current = getTopicMaxOffset(sinkTopic);
                            log.info(
                                    "[Restore] polling sinkTopic offset: current={}, expected={}",
                                    current,
                                    expectedSinkAfterFirstRun);
                            return current >= expectedSinkAfterFirstRun;
                        });

        Container.ExecResult savepointResult = container.savepointJob(jobId);
        Assertions.assertEquals(
                0,
                savepointResult.getExitCode(),
                "Savepoint failed: " + savepointResult.getStderr());

        Assertions.assertEquals(
                0,
                firstJobFuture.get().getExitCode(),
                "First job should exit successfully after savepoint");

        // These sends land after savepointJob(), which is precisely the window the comment
        // below describes: the name server can briefly drop an auto-created topic route
        // while the job is stopped. Confirm the route before writing, not only before the
        // restore that follows.
        waitForTopicRoute(sourceTopic);
        for (int i = 0; i < 15; i++) {
            Message msg = new Message(sourceTopic, (payload + "_restore_" + i).getBytes());
            producer.send(msg, new MessageQueue(sourceTopic, RocketMqContainer.BROKER_NAME, 0));
        }

        Awaitility.await()
                .pollInterval(2, TimeUnit.SECONDS)
                .atMost(1, TimeUnit.MINUTES)
                .until(() -> getTopicMaxOffset(sourceTopic) >= srcEndBeforeStart + 25);
        long srcEndAfterAll = getTopicMaxOffset(sourceTopic);
        Assertions.assertTrue(
                srcEndAfterAll >= srcEndBeforeStart + 25,
                "Source end offset should advance by at least 25, actual: "
                        + (srcEndAfterAll - srcEndBeforeStart));

        // The name server can briefly drop an auto-created topic route while the job is stopped
        // for a savepoint. Restore only after both dynamic topics are visible again: the restored
        // job's sink publishes to sinkTopic first, and a dropped sink route fails every send with
        // "No topic route info in name server" until the route is re-published.
        waitForTopicRoute(sourceTopic);
        waitForTopicRoute(sinkTopic);
        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.restoreJob(
                                "/rocketmq/rocketmq_source_restore.conf", jobId, restoreVariables);
                    } catch (Exception e) {
                        log.error("Restore job execution exception", e);
                        throw new RuntimeException(e);
                    }
                });

        Awaitility.await()
                .pollDelay(3, TimeUnit.SECONDS)
                .pollInterval(2, TimeUnit.SECONDS)
                .atMost(5, TimeUnit.MINUTES)
                .until(() -> getTopicMaxOffset(sinkTopic) >= expectedSinkAfterFirstRun + 15);

        long expectedTotal = expectedSinkAfterFirstRun + 15;
        long finalSinkOffset = awaitTopicMaxOffset(sinkTopic, expectedTotal, Duration.ofMinutes(1));
        Assertions.assertEquals(
                expectedTotal,
                finalSinkOffset,
                "Sink offset mismatch after restore - possible duplicate consumption. "
                        + "Expected: "
                        + expectedTotal
                        + ", actual: "
                        + finalSinkOffset);
        List<String> allSinkMessages = pollAllMessages(sinkTopic);
        Assertions.assertEquals(
                expectedTotal,
                allSinkMessages.size(),
                "Unexpected sink message count after restore. Expected: "
                        + expectedTotal
                        + ", actual: "
                        + allSinkMessages.size());
        long initialCount =
                allSinkMessages.stream().filter(body -> body.contains("_initial_")).count();
        long additionalCount =
                allSinkMessages.stream().filter(body -> body.contains("_additional_")).count();
        long restoreCount =
                allSinkMessages.stream().filter(body -> body.contains("_restore_")).count();
        Assertions.assertEquals(
                20, initialCount, "Expected 20 '_initial_' messages, got: " + initialCount);
        Assertions.assertEquals(
                10,
                additionalCount,
                "Expected 10 '_additional_' messages, got: " + additionalCount);
        Assertions.assertEquals(
                15, restoreCount, "Expected 15 '_restore_' messages, got: " + restoreCount);
    }

    /**
     * Reads every message stored in the topic, counting each stored message exactly once.
     *
     * <p>Messages are keyed by their physical position (broker, queue id, queue offset) because
     * {@code DefaultLitePullConsumer} in rocketmq-client 4.9.4 can hand the same stored message to
     * {@code poll()} twice around {@code seek()}: the pull task started by {@code assign()} may
     * already be past its cancellation check when {@code seek()} cancels it, and once the
     * replacement task has consumed the seek offset the stale batch (up to {@code pullBatchSize}
     * messages from the pre-seek position) is still put into the consumer's cache. That made the
     * restore test report phantom duplicates while the sink topic's max offset proved it held
     * exactly the expected number of messages. A duplicate really written by the connector occupies
     * its own queue offset, so it is still counted here.
     *
     * <p>The same race can also lose the seek: the old task can take the seek offset and then stop
     * on its cancellation check, so the replacement task finds no seek offset and, as no offset is
     * committed on the single-use topic, starts from the consumer's {@code consumeFromWhere}. The
     * default {@code CONSUME_FROM_LAST_OFFSET} starts at the queue's max offset, so that whole
     * queue was never read and the restore test reported fewer messages than the sink topic held.
     * The consumer therefore starts from the first offset, where the seek points on a topic that
     * starts at offset 0, and the read ends only once every stored message has been seen, not at
     * the first empty poll.
     *
     * @param topicName topic to read
     * @return message bodies in first-seen order, one entry per stored message
     */
    private List<String> pollAllMessages(String topicName) {
        Map<String, String> bodyByPosition = new LinkedHashMap<>();
        try {
            DefaultLitePullConsumer consumer =
                    RocketMqAdminUtil.initDefaultLitePullConsumer(newConfiguration(), false);
            consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
            consumer.start();
            Map<MessageQueue, TopicOffset> queueOffsets =
                    RetryUtils.retryWithException(
                            () ->
                                    RocketMqAdminUtil.offsetTopics(
                                                    newConfiguration(),
                                                    Lists.newArrayList(topicName))
                                            .get(0),
                            new RetryUtils.RetryMaterial(
                                    Constant.OPERATION_RETRY_TIME,
                                    false,
                                    exception -> exception instanceof RocketMqConnectorException,
                                    Constant.OPERATION_RETRY_SLEEP));
            consumer.assign(queueOffsets.keySet());
            long storedMessages = 0;
            for (MessageQueue mq : queueOffsets.keySet()) {
                TopicOffset offset = queueOffsets.get(mq);
                consumer.seek(mq, offset.getMinOffset());
                storedMessages += offset.getMaxOffset() - offset.getMinOffset();
            }
            long deadline = System.currentTimeMillis() + 30_000;
            while (bodyByPosition.size() < storedMessages
                    && System.currentTimeMillis() < deadline) {
                for (MessageExt msg : consumer.poll(1000)) {
                    String position =
                            msg.getBrokerName()
                                    + "#"
                                    + msg.getQueueId()
                                    + "#"
                                    + msg.getQueueOffset();
                    bodyByPosition.putIfAbsent(
                            position, new String(msg.getBody(), StandardCharsets.UTF_8));
                }
            }
            consumer.shutdown();
        } catch (Exception e) {
            log.warn("Failed to poll messages from {}: {}", topicName, e.getMessage(), e);
        }
        return new ArrayList<>(bodyByPosition.values());
    }

    /**
     * Waits until every row a sink job wrote is visible to an admin offset read, before the single
     * consuming read that follows.
     *
     * <p>Each sink test uses a topic of its own, so every queue starts at offset 0 and the summed
     * max offset is exactly the number of rows stored. Without this wait the read can poll before
     * the last rows are readable and the count assertion fails low. Retrying the read instead is
     * not an option, because {@link #getRocketMqConsumerData(String)} commits offsets as it reads,
     * so a second call would resume past what the first consumed.
     *
     * @param topicName the per-invocation topic the job just wrote to
     */
    private void awaitSinkRowsVisible(String topicName) {
        awaitTopicMaxOffset(topicName, EXPECTED_SINK_ROWS, Duration.ofMinutes(1));
    }

    /**
     * Waits for RocketMQ admin offset visibility and returns the successful observed offset.
     *
     * <p>This keeps the final restore assertion from depending on a single broker metadata read.
     */
    private long awaitTopicMaxOffset(String topicName, long expectedOffset, Duration timeout) {
        AtomicLong observedOffset = new AtomicLong();
        Awaitility.await()
                .pollInterval(2, TimeUnit.SECONDS)
                .atMost(timeout)
                .until(
                        () -> {
                            long current = getTopicMaxOffset(topicName);
                            observedOffset.set(current);
                            return current >= expectedOffset;
                        });
        return observedOffset.get();
    }

    /**
     * Reads topic max offsets with retries because RocketMQ admin queries can temporarily fail
     * during restore and broker channel transitions.
     */
    private long getTopicMaxOffset(String topicName) {
        try {
            List<Map<MessageQueue, TopicOffset>> offsetTopics =
                    RetryUtils.retryWithException(
                            () ->
                                    RocketMqAdminUtil.offsetTopics(
                                            newConfiguration(), Lists.newArrayList(topicName)),
                            new RetryUtils.RetryMaterial(
                                    Constant.OPERATION_RETRY_TIME,
                                    true,
                                    exception -> true,
                                    Constant.OPERATION_RETRY_SLEEP));
            if (offsetTopics.isEmpty()) {
                return 0;
            }
            Map<MessageQueue, TopicOffset> offsetMap = offsetTopics.get(0);
            long total = 0;
            for (TopicOffset offset : offsetMap.values()) {
                total += offset.getMaxOffset();
            }
            return total;
        } catch (Exception e) {
            log.warn("Failed to get max offset for topic {}: {}", topicName, e.getMessage());
            return 0;
        }
    }

    /**
     * Returns a collision-resistant suffix for broker resources shared by template invocations.
     * RocketMQ accepts independent topic creation requests, so no synchronization is needed for
     * UUID-backed resource names.
     *
     * @return UUID text without separators, suitable for topic and consumer-group names
     */
    private String uniqueTestSuffix() {
        return UUID.randomUUID().toString().replace("-", "");
    }
}
