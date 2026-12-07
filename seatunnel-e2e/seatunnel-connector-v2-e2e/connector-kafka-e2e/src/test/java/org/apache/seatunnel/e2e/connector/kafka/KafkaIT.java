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

package org.apache.seatunnel.e2e.connector.kafka;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.DefaultSinkWriterContext;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaBaseConstants;
import org.apache.seatunnel.connectors.seatunnel.kafka.config.MessageFormat;
import org.apache.seatunnel.connectors.seatunnel.kafka.serialize.DefaultSeaTunnelRowSerializer;
import org.apache.seatunnel.connectors.seatunnel.kafka.sink.KafkaSink;
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaSinkState;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.container.TestContainerId;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.format.avro.AvroDeserializationSchema;
import org.apache.seatunnel.format.avro.AvroSerializationSchema;
import org.apache.seatunnel.format.protobuf.ProtobufDeserializationSchema;
import org.apache.seatunnel.format.text.TextSerializationSchema;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.TransactionListing;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.shaded.org.awaitility.Awaitility;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.DockerLoggerFactory;

import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.testcontainers.shaded.org.awaitility.Awaitility.given;

@Slf4j
public class KafkaIT extends AbstractKafkaIT {
    private static final String EXACTLY_ONCE_SOURCE_TOPIC_VARIABLE = "sourceTopic";
    private static final String EXACTLY_ONCE_SINK_TOPIC_VARIABLE = "sinkTopic";
    private static final String EXACTLY_ONCE_CONSUMER_GROUP_VARIABLE = "consumerGroup";

    private static final String KAFKA_IMAGE_NAME = "confluentinc/cp-kafka:7.0.9";

    private static final String KAFKA_HOST = "kafkaCluster";

    private static final MessageFormat DEFAULT_FORMAT = MessageFormat.JSON;

    private static final String DEFAULT_FIELD_DELIMITER = ",";

    private KafkaProducer<byte[], byte[]> producer;

    private KafkaContainer kafkaContainer;

    private List<ConsumerRecord<String, String>> nativeData;

    /**
     * Topics created dynamically during tests.
     *
     * <p>They are cleaned up in {@link #tearDown()} to keep later Kafka E2E cases isolated.
     */
    private final List<String> dynamicTopics = new CopyOnWriteArrayList<>();

    private final AtomicInteger startModeTestSequence = new AtomicInteger();

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        kafkaContainer =
                new KafkaContainer(DockerImageName.parse(KAFKA_IMAGE_NAME))
                        .withNetwork(NETWORK)
                        .withNetworkAliases(KAFKA_HOST)
                        .withLogConsumer(
                                new Slf4jLogConsumer(
                                        DockerLoggerFactory.getLogger(KAFKA_IMAGE_NAME)));
        Startables.deepStart(Stream.of(kafkaContainer)).join();
        log.info("Kafka container started");
        given().ignoreExceptions()
                .atLeast(100, TimeUnit.MILLISECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .atMost(180, SECONDS)
                .untilAsserted(this::initKafkaProducer);

        Properties adminProps = new Properties();
        adminProps.put(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
        // Set the retention time to -1 to read data older than 7 days.
        try (AdminClient adminClient = AdminClient.create(adminProps)) {
            NewTopic testTopicSource = new NewTopic("test_topic_source", 1, (short) 1);
            testTopicSource.configs(Collections.singletonMap("retention.ms", "-1"));

            NewTopic testTopicNativeSource = new NewTopic("test_topic_native_source", 1, (short) 1);
            testTopicNativeSource.configs(Collections.singletonMap("retention.ms", "-1"));

            NewTopic testTopicSourceWithTimestamp =
                    new NewTopic("test_topic_source_timestamp", 1, (short) 1);
            testTopicSourceWithTimestamp.configs(Collections.singletonMap("retention.ms", "-1"));

            NewTopic testTopicSourceSkipPartition =
                    new NewTopic("test_topic_source_skip_partition", 2, (short) 1);
            testTopicSourceSkipPartition.configs(Collections.singletonMap("retention.ms", "-1"));

            NewTopic kafkaExactlyOnceSource =
                    new NewTopic("kafka_topic_exactly_once_1", 1, (short) 1);
            kafkaExactlyOnceSource.configs(Collections.singletonMap("retention.ms", "-1"));

            NewTopic kafkaExactlyOnceSink =
                    new NewTopic("kafka_topic_exactly_once_2", 1, (short) 1);
            kafkaExactlyOnceSink.configs(Collections.singletonMap("retention.ms", "-1"));

            NewTopic kafkaExactlyOnceBatchSource =
                    new NewTopic("kafka_topic_exactly_batch_once_1", 1, (short) 1);
            kafkaExactlyOnceBatchSource.configs(Collections.singletonMap("retention.ms", "-1"));

            NewTopic kafkaExactlyOnceBatchSink =
                    new NewTopic("kafka_topic_exactly_batch_once_2", 1, (short) 1);
            kafkaExactlyOnceBatchSink.configs(Collections.singletonMap("retention.ms", "-1"));

            List<NewTopic> topics =
                    Arrays.asList(
                            testTopicSource,
                            testTopicNativeSource,
                            testTopicSourceWithTimestamp,
                            testTopicSourceSkipPartition,
                            kafkaExactlyOnceSource,
                            kafkaExactlyOnceSink,
                            kafkaExactlyOnceBatchSource,
                            kafkaExactlyOnceBatchSink);
            adminClient.createTopics(topics).all().get(60, SECONDS);

            List<String> topicNames =
                    topics.stream().map(NewTopic::name).collect(Collectors.toList());
            given().ignoreExceptions()
                    .atLeast(100, TimeUnit.MILLISECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .atMost(60, SECONDS)
                    .untilAsserted(
                            () -> {
                                Map<String, TopicDescription> desc =
                                        adminClient
                                                .describeTopics(topicNames)
                                                .allTopicNames()
                                                .get(30, SECONDS);
                                Assertions.assertEquals(topicNames.size(), desc.size());
                            });
            // Leader visibility in the admin metadata view does not guarantee the broker the
            // job's own Kafka client connects to has finished propagating the partition
            // leader. Wait for a non-null leader on every partition; the static topics below
            // are then written by generateTestData, whose produce itself forces end-to-end
            // propagation before any test submits a job. A produce/consume/deleteRecords
            // warm-up is intentionally NOT applied here: deleteRecords would advance the log
            // start offset and break tests that read with absolute offsets
            // (specific_offsets / restore), e.g. testKafkaSpecificOffsetsToConsole.
            waitForKafkaTopicsReady(topicNames);
        }

        log.info("Write 100 records to topic test_topic_source");
        DefaultSeaTunnelRowSerializer serializer =
                DefaultSeaTunnelRowSerializer.create(
                        "test_topic_source",
                        SEATUNNEL_ROW_TYPE,
                        DEFAULT_FORMAT,
                        DEFAULT_FIELD_DELIMITER,
                        null);
        generateTestData(serializer::serializeRow, 0, 100);

        DefaultSeaTunnelRowSerializer rowSerializer =
                DefaultSeaTunnelRowSerializer.createWithPartitionAndTimestampFields(
                        "test_topic_source_timestamp",
                        DEFAULT_FORMAT,
                        new SeaTunnelRowType(
                                new String[] {"id", "timestamp", KafkaBaseConstants.PARTITION},
                                new SeaTunnelDataType[] {
                                    BasicType.LONG_TYPE, BasicType.LONG_TYPE, BasicType.INT_TYPE
                                }),
                        "",
                        null);

        DefaultSeaTunnelRowSerializer topicSourceSkipPartition =
                DefaultSeaTunnelRowSerializer.createWithPartitionAndTimestampFields(
                        "test_topic_source_skip_partition",
                        DEFAULT_FORMAT,
                        new SeaTunnelRowType(
                                new String[] {"id", "timestamp", KafkaBaseConstants.PARTITION},
                                new SeaTunnelDataType[] {
                                    BasicType.LONG_TYPE, BasicType.LONG_TYPE, BasicType.INT_TYPE
                                }),
                        "",
                        null);

        generateWithTimestampTestData(rowSerializer::serializeRow, 0, 100, 1738395840000L, 0);

        generateWithTimestampTestData(
                topicSourceSkipPartition::serializeRow, 0, 100, 1738395840000L, 0);
        generateWithTimestampTestData(
                topicSourceSkipPartition::serializeRow, 100, 200, 1738396200000L, 1);

        String topicName = "test_topic_native_source";
        generateNativeTestData("test_topic_native_source", 0, 100);
        nativeData = getKafkaRecordData(topicName);
    }

    @AfterAll
    @Override
    public void tearDown() throws Exception {
        if (!dynamicTopics.isEmpty()) {
            try (AdminClient adminClient = createKafkaAdmin()) {
                adminClient.deleteTopics(dynamicTopics).all().get();
                log.info("Deleted {} dynamic test topics", dynamicTopics.size());
            } catch (Exception e) {
                log.warn("Failed to delete dynamic test topics: {}", e.getMessage());
            }
        }
        if (producer != null) {
            producer.close();
        }
        if (kafkaContainer != null) {
            kafkaContainer.close();
        }
    }

    @TestTemplate
    public void testSinkKafka(TestContainer container) throws IOException, InterruptedException {
        Container.ExecResult execResult = container.executeJob("/kafka_sink_fake_to_kafka.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        String topicName = "test_topic";
        Map<String, String> data = getKafkaConsumerData(topicName);
        ObjectMapper objectMapper = new ObjectMapper();
        String key = data.keySet().iterator().next();
        ObjectNode objectNode = objectMapper.readValue(key, ObjectNode.class);
        Assertions.assertTrue(objectNode.has("c_map"));
        Assertions.assertTrue(objectNode.has("c_string"));
        Assertions.assertEquals(10, data.size());
    }

    @TestTemplate
    public void testNativeSinkKafka(TestContainer container)
            throws IOException, InterruptedException {
        String topicNativeName = "test_topic_native_sink";

        Container.ExecResult execResultNative = container.executeJob("/kafka_native_to_kafka.conf");
        Assertions.assertEquals(0, execResultNative.getExitCode(), execResultNative.getStderr());

        List<ConsumerRecord<String, String>> dataNative = getKafkaRecordData(topicNativeName);

        Assertions.assertEquals(dataNative.size(), nativeData.size());

        for (int i = 0; i < nativeData.size(); i++) {
            ConsumerRecord<String, String> oldRecord = nativeData.get(i);
            ConsumerRecord<String, String> newRecord = dataNative.get(i);
            Assertions.assertEquals(oldRecord.key(), newRecord.key());
            Assertions.assertEquals(
                    convertHeadersToMap(oldRecord.headers()),
                    convertHeadersToMap(newRecord.headers()));
            Assertions.assertEquals(oldRecord.partition(), newRecord.partition());
            Assertions.assertEquals(oldRecord.timestamp(), newRecord.timestamp());
            Assertions.assertEquals(oldRecord.value(), newRecord.value());
        }
    }

    private Map<String, String> convertHeadersToMap(Headers headers) {
        Map<String, String> map = new HashMap<>();
        for (Header header : headers) {
            map.put(header.key(), new String(header.value(), StandardCharsets.UTF_8));
        }
        return map;
    }

    @TestTemplate
    public void testTextFormatSinkKafka(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/textFormatIT/fake_source_to_text_sink_kafka.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        String topicName = "test_text_topic";
        Map<String, String> data = getKafkaConsumerData(topicName);
        Assertions.assertEquals(10, data.size());
    }

    @TestTemplate
    public void testSinkKafkaWithHeaders(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult = container.executeJob("/kafka_sink_with_headers.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        String topicName = "test_topic_headers";
        List<ConsumerRecord<String, String>> records = getKafkaRecordData(topicName);

        Assertions.assertEquals(10, records.size());

        // Verify that headers contain the expected fields (id, name)
        for (ConsumerRecord<String, String> record : records) {
            Map<String, String> headers = convertHeadersToMap(record.headers());

            // Verify headers contain id and name
            Assertions.assertTrue(headers.containsKey("id"), "Header should contain 'id' field");
            Assertions.assertTrue(
                    headers.containsKey("name"), "Header should contain 'name' field");

            // Verify the value (payload) is a JSON object
            ObjectMapper objectMapper = new ObjectMapper();
            ObjectNode payloadNode = objectMapper.readValue(record.value(), ObjectNode.class);

            // Verify payload does NOT contain the header fields (id, name)
            Assertions.assertFalse(
                    payloadNode.has("id"),
                    "Payload should NOT contain 'id' field (it's in headers)");
            Assertions.assertFalse(
                    payloadNode.has("name"),
                    "Payload should NOT contain 'name' field (it's in headers)");

            // Verify payload contains the non-header fields (age, email, description)
            Assertions.assertTrue(payloadNode.has("age"), "Payload should contain 'age' field");
            Assertions.assertTrue(payloadNode.has("email"), "Payload should contain 'email' field");
            Assertions.assertTrue(
                    payloadNode.has("description"), "Payload should contain 'description' field");
        }
    }

    @TestTemplate
    public void testSourceKafkaWithHeaders(TestContainer container)
            throws IOException, InterruptedException {
        String topicName = "test_topic_source_headers";

        // Produce 10 records with JSON value and Kafka headers
        try {
            for (int i = 0; i < 10; i++) {
                byte[] value =
                        ("{\"user_id\":" + i + ",\"name\":\"user_" + i + "\"}")
                                .getBytes(StandardCharsets.UTF_8);
                Header corrHeader =
                        new RecordHeader(
                                "correlation_id", ("corr-" + i).getBytes(StandardCharsets.UTF_8));
                Header traceHeader =
                        new RecordHeader(
                                "trace_id", ("trace-" + i).getBytes(StandardCharsets.UTF_8));
                ProducerRecord<byte[], byte[]> record =
                        new ProducerRecord<>(
                                topicName,
                                null,
                                null,
                                null,
                                value,
                                Arrays.asList(corrHeader, traceHeader));
                producer.send(record).get();
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        producer.flush();

        Container.ExecResult execResult =
                container.executeJob("/kafka/kafka_source_with_headers.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        // Additional verification: read records back and check header fields are accessible
        List<ConsumerRecord<String, String>> records = getKafkaRecordData(topicName);
        Assertions.assertEquals(10, records.size());

        for (int i = 0; i < records.size(); i++) {
            ConsumerRecord<String, String> record = records.get(i);
            Map<String, String> headers = convertHeadersToMap(record.headers());

            Assertions.assertTrue(
                    headers.containsKey("correlation_id"),
                    "Record should contain 'correlation_id' header");
            Assertions.assertTrue(
                    headers.containsKey("trace_id"), "Record should contain 'trace_id' header");
            Assertions.assertTrue(
                    headers.get("correlation_id").startsWith("corr-"),
                    "correlation_id header value should start with 'corr-'");
            Assertions.assertTrue(
                    headers.get("trace_id").startsWith("trace-"),
                    "trace_id header value should start with 'trace-'");
        }
    }

    @TestTemplate
    public void testDefaultRandomSinkKafka(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/kafka_default_sink_fake_to_kafka.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        String topicName = "topic_default_sink_test";
        List<String> data = getKafkaConsumerListData(topicName);
        Assertions.assertEquals(10, data.size());
    }

    @TestTemplate
    public void testExtractTopicFunction(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult = container.executeJob("/extractTopic_fake_to_kafka.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        String topicName = "test_extract_topic";
        Map<String, String> data = getKafkaConsumerData(topicName);
        ObjectMapper objectMapper = new ObjectMapper();
        String key = data.keySet().iterator().next();
        ObjectNode objectNode = objectMapper.readValue(key, ObjectNode.class);
        Assertions.assertTrue(objectNode.has("c_map"));
        Assertions.assertTrue(objectNode.has("c_string"));
        Assertions.assertEquals(10, data.size());
    }

    @TestTemplate
    public void testSourceKafkaTextToConsole(TestContainer container)
            throws IOException, InterruptedException {
        TextSerializationSchema serializer =
                TextSerializationSchema.builder()
                        .seaTunnelRowType(SEATUNNEL_ROW_TYPE)
                        .delimiter(",")
                        .build();
        generateTestData(
                row -> new ProducerRecord<>("test_topic_text", null, serializer.serialize(row)),
                0,
                100);
        Container.ExecResult execResult =
                container.executeJob("/textFormatIT/kafka_source_text_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testTextFormatWithNoSchema(TestContainer container)
            throws IOException, InterruptedException {
        try {
            for (int i = 0; i < 100; i++) {
                ProducerRecord<byte[], byte[]> producerRecord =
                        new ProducerRecord<>(
                                "test_topic_text_no_schema", null, "abcdef".getBytes());
                producer.send(producerRecord).get();
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        } finally {
            producer.flush();
        }
        Container.ExecResult execResult =
                container.executeJob("/textFormatIT/kafka_source_text_with_no_schema.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testSourceKafkaToAssertWithMaxPollRecords1(TestContainer container)
            throws IOException, InterruptedException {
        TextSerializationSchema serializer =
                TextSerializationSchema.builder()
                        .seaTunnelRowType(SEATUNNEL_ROW_TYPE)
                        .delimiter(",")
                        .build();
        generateTestData(
                row ->
                        new ProducerRecord<>(
                                "test_topic_text_max_poll_records_1",
                                null,
                                serializer.serialize(row)),
                0,
                100);
        Container.ExecResult execResult =
                container.executeJob("/kafka/kafka_source_to_assert_with_max_poll_records_1.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testSourceKafkaTextToConsoleAssertCatalogTable(TestContainer container)
            throws IOException, InterruptedException {
        TextSerializationSchema serializer =
                TextSerializationSchema.builder()
                        .seaTunnelRowType(SEATUNNEL_ROW_TYPE)
                        .delimiter(",")
                        .build();
        generateTestData(
                row -> new ProducerRecord<>("test_topic_text", null, serializer.serialize(row)),
                0,
                100);
        Container.ExecResult execResult =
                container.executeJob("/textFormatIT/kafka_source_text_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testSourceKafkaTopicWithMultipleDotConsoleAssertCatalogTable(
            TestContainer container) throws IOException, InterruptedException {
        TextSerializationSchema serializer =
                TextSerializationSchema.builder()
                        .seaTunnelRowType(SEATUNNEL_ROW_TYPE)
                        .delimiter(",")
                        .build();
        generateTestData(
                row ->
                        new ProducerRecord<>(
                                "test.multiple.point.topic.json", null, serializer.serialize(row)),
                0,
                10);
        Container.ExecResult execResult =
                container.executeJob(
                        "/textFormatIT/kafka_source_topic_multiple_point_text_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testSourceKafkaJsonToConsole(TestContainer container)
            throws IOException, InterruptedException {
        DefaultSeaTunnelRowSerializer serializer =
                DefaultSeaTunnelRowSerializer.create(
                        "test_topic_json",
                        SEATUNNEL_ROW_TYPE,
                        DEFAULT_FORMAT,
                        DEFAULT_FIELD_DELIMITER,
                        null);
        generateTestData(row -> serializer.serializeRow(row), 0, 100);
        Container.ExecResult execResult =
                container.executeJob("/jsonFormatIT/kafka_source_json_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testSourceKafkaJsonFormatErrorHandleWaySkipToConsole(TestContainer container)
            throws IOException, InterruptedException {
        DefaultSeaTunnelRowSerializer serializer =
                DefaultSeaTunnelRowSerializer.create(
                        "test_topic_error_message",
                        SEATUNNEL_ROW_TYPE,
                        DEFAULT_FORMAT,
                        DEFAULT_FIELD_DELIMITER,
                        null);
        generateTestData(serializer::serializeRow, 0, 10);
        Container.ExecResult execResult =
                container.executeJob(
                        "/kafka/kafkasource_format_error_handle_way_skip_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testSourceKafkaJsonFormatErrorHandleWayFailToConsole(TestContainer container)
            throws IOException, InterruptedException {
        TextSerializationSchema serializer =
                TextSerializationSchema.builder()
                        .seaTunnelRowType(SEATUNNEL_ROW_TYPE)
                        .delimiter(DEFAULT_FIELD_DELIMITER)
                        .build();

        generateTestData(
                row -> {
                    Object[] fields = row.getFields().clone();
                    fields[0] = "bad_id_" + fields[0];
                    SeaTunnelRow badRow = new SeaTunnelRow(fields);
                    byte[] value = serializer.serialize(badRow);
                    return new ProducerRecord<>("test_topic_error_message", null, value);
                },
                0,
                100);
        Container.ExecResult execResult =
                container.executeJob(
                        "/kafka/kafkasource_format_error_handle_way_fail_to_console.conf");
        String serverLogs = container.getServerLogs();
        Assertions.assertTrue(
                execResult.getExitCode() != 0
                        || serverLogs.contains("NumberFormatException")
                        || serverLogs.contains("For input string"),
                "Expected format error and job failure when format_error_handle_way = fail, "
                        + "but exit code was "
                        + execResult.getExitCode());
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK},
            disabledReason =
                    "The implementation of the Spark engine does not currently support metadata.")
    public void testSourceKafkaTextEventTimeToAssert(TestContainer container)
            throws IOException, InterruptedException {
        long fixedTimestamp = 1738395840000L;
        TextSerializationSchema serializer =
                TextSerializationSchema.builder()
                        .seaTunnelRowType(SEATUNNEL_ROW_TYPE)
                        .delimiter(",")
                        .build();
        generateTestData(
                row ->
                        new ProducerRecord<>(
                                "test_topic_text_eventtime",
                                null,
                                fixedTimestamp,
                                null,
                                serializer.serialize(row)),
                0,
                10);
        Container.ExecResult execResult =
                container.executeJob(
                        "/textFormatIT/kafka_source_text_with_event_time_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testSourceKafka(TestContainer container) throws IOException, InterruptedException {
        testKafkaLatestToConsole(container);
        testKafkaEarliestToConsole(container);
        testKafkaSpecificOffsetsToConsole(container);
        testKafkaTimestampToConsole(container);
    }

    @TestTemplate
    @DisabledOnContainer(
            type = {EngineType.SPARK, EngineType.FLINK},
            value = {})
    public void testDynamicPartitionDiscovery(TestContainer container)
            throws InterruptedException, ExecutionException {

        final String sourceTopic = "test_topic_dynamic_partition";
        final String outputTopic = "test_topic_dynamic_partition_output";
        final String jobId = "18696753645407";

        // Write initial data to the existing partition (partition 0)
        for (int i = 0; i < 10; i++) {
            String message =
                    String.format(
                            "{\"id\":%d,\"message\":\"initial_message_%d\",\"timestamp\":%d}",
                            i, i, System.currentTimeMillis());
            producer.send(new ProducerRecord<>(sourceTopic, null, message.getBytes()));
        }
        producer.flush();

        // Start the streaming job asynchronously
        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob(
                                "/kafka/kafka_dynamic_partition_discovery.conf", jobId);
                    } catch (Exception e) {
                        log.error("Dynamic partition discovery job execution exception", e);
                        throw new RuntimeException(e);
                    }
                });

        // Wait for job to be RUNNING before changing partitions.
        awaitJobRunning(container, jobId);

        try (AdminClient adminClient = createKafkaAdmin()) {
            Map<String, NewPartitions> newPartitions = new HashMap<>();
            newPartitions.put(sourceTopic, NewPartitions.increaseTo(2));
            adminClient.createPartitions(newPartitions).all().get();
            log.info("Successfully created new partition for topic: {}", sourceTopic);
        }

        Awaitility.await()
                .pollInterval(1, SECONDS)
                .atMost(30, SECONDS)
                .untilAsserted(
                        () -> {
                            try (AdminClient adminClient = createKafkaAdmin()) {
                                Map<String, TopicDescription> topicDescriptions =
                                        adminClient
                                                .describeTopics(Arrays.asList(sourceTopic))
                                                .allTopicNames()
                                                .get();
                                Assertions.assertTrue(
                                        topicDescriptions.get(sourceTopic).partitions().size()
                                                >= 2);
                            }
                        });

        AtomicInteger partitionProbeId = new AtomicInteger();
        Awaitility.await()
                .pollInterval(2, SECONDS)
                .atMost(2, MINUTES)
                .untilAsserted(
                        () -> {
                            int currentProbeId = partitionProbeId.getAndIncrement();
                            String probeMessage =
                                    String.format(
                                            "{\"id\":%d,\"message\":\"partition_probe_%d\",\"timestamp\":%d}",
                                            10000 + currentProbeId,
                                            currentProbeId,
                                            System.currentTimeMillis());
                            producer.send(
                                    new ProducerRecord<>(
                                            sourceTopic, 1, null, probeMessage.getBytes()));
                            producer.flush();

                            Assertions.assertTrue(
                                    countKafkaMessagesContaining(outputTopic, "partition_probe_")
                                            > 0,
                                    "SeaTunnel should discover and consume the new Kafka partition");
                        });

        for (int i = 0; i < 15; i++) {
            String message =
                    String.format(
                            "{\"id\":%d,\"message\":\"new_partition_message_%d\",\"timestamp\":%d}",
                            i + 100, i, System.currentTimeMillis());
            producer.send(new ProducerRecord<>(sourceTopic, 1, null, message.getBytes()));
        }
        producer.flush();

        Awaitility.await()
                .pollInterval(2, SECONDS)
                .atMost(2, MINUTES)
                .untilAsserted(
                        () -> {
                            long newPartitionMessageCount =
                                    countKafkaMessagesContaining(
                                            outputTopic, "new_partition_message_");
                            log.info(
                                    "New partition output message count: {}",
                                    newPartitionMessageCount);
                            Assertions.assertTrue(
                                    newPartitionMessageCount >= 15,
                                    "All messages from the discovered Kafka partition should be consumed");
                        });

        try (AdminClient adminClient = createKafkaAdmin()) {
            Map<String, TopicDescription> topicDescriptions =
                    adminClient.describeTopics(Arrays.asList(sourceTopic)).allTopicNames().get();
            TopicDescription topicDescription = topicDescriptions.get(sourceTopic);
            int partitionCount = topicDescription.partitions().size();
            log.info("Current partition count for topic {}: {}", sourceTopic, partitionCount);
            Assertions.assertTrue(partitionCount >= 2, "Partition count should be at least 2");
        }

        log.info("Dynamic partition discovery test completed successfully");
    }

    // ------------------------------ restore --------------------------------
    // ----------------------------- EARLIEST MODE -----------------------------
    @TestTemplate
    @DisabledOnContainer(
            type = {EngineType.SPARK, EngineType.FLINK},
            value = {})
    public void testSourceKafkaRestoreWithEarliestMode(TestContainer container)
            throws IOException, InterruptedException {

        String resourceSuffix = startModeTopic(container, "restore-earliest");
        final String sourceTopic = resourceSuffix + "_source";
        final String sinkTopic = resourceSuffix + "_sink";
        final String consumerGroup = resourceSuffix + "_group";
        final String payload = "Seatunnel Restore Test Data";
        final String jobId = "18696753645408";
        List<String> restoreVariables =
                buildKafkaRestoreVariables(sourceTopic, sinkTopic, consumerGroup);

        // The Kafka broker is shared across all engine variants in this class, so restore tests
        // need dedicated topics and groups to avoid inheriting offsets from earlier template runs.
        createKafkaTopic(sourceTopic);
        createKafkaTopic(sinkTopic);

        // Write 20 initial records with unique keys (avoid any potential dedup logic
        // elsewhere).
        for (int i = 0; i < 20; i++) {
            producer.send(
                    new ProducerRecord<>(sourceTopic, ("key_" + i).getBytes(), payload.getBytes()));
        }
        producer.flush();

        // Capture source end offset (LEO) on partition 0 before starting the job.
        long srcEndBeforeStart = endOffsetOnP0(sourceTopic);

        // Start the first streaming job asynchronously.
        CompletableFuture<Container.ExecResult> firstJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/kafka/kafkasource_restore_with_earliest_mode.conf",
                                        jobId,
                                        restoreVariables.toArray(new String[0]));
                            } catch (Exception e) {
                                log.error("First job execution exception", e);
                                throw new RuntimeException(e);
                            }
                        });

        awaitJobRunning(container, jobId);
        waitForStreamingJobStartup(firstJobFuture);

        // Produce 10 additional records after the job starts.
        for (int i = 0; i < 10; i++) {
            producer.send(
                    new ProducerRecord<>(
                            sourceTopic,
                            ("key_additional_" + i).getBytes(),
                            (payload + "_additional").getBytes()));
        }
        producer.flush();

        // In earliest mode, first run should consume at least initial 20 + additional
        // 10.
        final long expectedSinkAfterFirstRun = srcEndBeforeStart + 10;
        Awaitility.await()
                .pollInterval(2, SECONDS)
                .atMost(2, MINUTES)
                .until(() -> visibleCountOnP0(sinkTopic) == expectedSinkAfterFirstRun);

        // Savepoint the running job (so restore should continue from this position).
        assertCommandSucceeded("Savepoint", container.savepointJob(jobId));
        assertCommandSucceeded("Initial job", waitForJobResult(firstJobFuture));

        // Append 15 records after savepoint, used to validate restore progress.
        for (int i = 0; i < 15; i++) {
            producer.send(
                    new ProducerRecord<>(
                            sourceTopic,
                            ("key_restore_" + i).getBytes(),
                            (payload + "_restore").getBytes()));
        }
        producer.flush();

        // Source end offset should move forward by at least 25 (10 + 15) from the
        // captured point.
        long srcEndAfterAll = endOffsetOnP0(sourceTopic);
        Assertions.assertTrue(
                srcEndAfterAll == srcEndBeforeStart + 25,
                "Final end offset should advance by at least 25");

        // Deliberately move the consumer-group offset past the savepoint position.
        // Restore must still use the checkpointed split offsets instead of the external group
        // offset, otherwise the 15 post-savepoint records will be skipped.
        commitOffset(sourceTopic, consumerGroup, srcEndAfterAll);

        // Restore the job from the savepoint asynchronously.
        CompletableFuture<Container.ExecResult> restoredJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.restoreJob(
                                        "/kafka/kafkasource_restore_with_earliest_mode.conf",
                                        jobId,
                                        restoreVariables.toArray(new String[0]));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        awaitJobRunning(container, jobId);
        waitForStreamingJobStartup(restoredJobFuture);

        // After restore, sink should advance by the 15 newly produced records at
        // minimum.
        Awaitility.await()
                .pollInterval(2, SECONDS)
                .atMost(5, MINUTES)
                .until(() -> visibleCountOnP0(sinkTopic) == expectedSinkAfterFirstRun + 15);
        assertCommandSucceeded("Restored job cancellation", container.cancelJob(jobId));
        assertCommandSucceeded("Restored job", waitForJobResult(restoredJobFuture));
    }

    // ------------------------------ LATEST MODE ------------------------------

    @TestTemplate
    @DisabledOnContainer(
            type = {EngineType.SPARK, EngineType.FLINK},
            value = {})
    public void testSourceKafkaRestoreWithLatestMode(TestContainer container)
            throws IOException, InterruptedException {

        String resourceSuffix = startModeTopic(container, "restore-latest");
        final String sourceTopic = resourceSuffix + "_source";
        final String sinkTopic = resourceSuffix + "_sink";
        final String consumerGroup = resourceSuffix + "_group";
        final String payload = "Seatunnel Restore Test Data Latest";
        final String firstRunPayload = payload + "_additional";
        final String restorePayload = payload + "_restore";
        final String jobId = "18696753645410";
        List<String> restoreVariables =
                buildKafkaRestoreVariables(sourceTopic, sinkTopic, consumerGroup);

        createKafkaTopic(sourceTopic);
        createKafkaTopic(sinkTopic);

        // Write 20 initial records before starting the job.
        for (int i = 0; i < 20; i++) {
            producer.send(
                    new ProducerRecord<>(sourceTopic, ("key_" + i).getBytes(), payload.getBytes()));
        }
        producer.flush();

        long srcEndBeforeStart = endOffsetOnP0(sourceTopic);

        CompletableFuture<Container.ExecResult> firstJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/kafka/kafkasource_restore_with_latest_mode.conf",
                                        jobId,
                                        restoreVariables.toArray(new String[0]));
                            } catch (Exception e) {
                                log.error("First job execution exception", e);
                                throw new RuntimeException(e);
                            }
                        });

        awaitJobRunning(container, jobId);
        waitForStreamingJobStartup(firstJobFuture);

        AtomicInteger latestModeProbeId = new AtomicInteger();
        Awaitility.await()
                .pollInterval(2, SECONDS)
                .atMost(2, MINUTES)
                .untilAsserted(
                        () -> {
                            int currentProbeId = latestModeProbeId.getAndIncrement();
                            String probePayload = payload + "_probe_" + currentProbeId;
                            producer.send(
                                    new ProducerRecord<>(
                                            sourceTopic,
                                            ("key_probe_" + currentProbeId).getBytes(),
                                            probePayload.getBytes()));
                            producer.flush();

                            Assertions.assertTrue(
                                    countKafkaMessagesContaining(sinkTopic, payload + "_probe_")
                                            > 0,
                                    "Latest mode source should consume records produced after startup");
                        });

        // Produce 10 records after job start; latest mode should consume only these 10
        // initially.
        for (int i = 0; i < 10; i++) {
            producer.send(
                    new ProducerRecord<>(
                            sourceTopic,
                            ("key_additional_" + i).getBytes(),
                            firstRunPayload.getBytes()));
        }
        producer.flush();

        Awaitility.await()
                .pollInterval(2, SECONDS)
                .atMost(2, MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        10, countKafkaMessages(sinkTopic, firstRunPayload)));

        assertCommandSucceeded("Savepoint", container.savepointJob(jobId));
        assertCommandSucceeded("Initial job", waitForJobResult(firstJobFuture));

        // Append 15 more records after savepoint.
        for (int i = 0; i < 15; i++) {
            producer.send(
                    new ProducerRecord<>(
                            sourceTopic,
                            ("key_restore_" + i).getBytes(),
                            restorePayload.getBytes()));
        }
        producer.flush();

        long srcEndAfterAll = endOffsetOnP0(sourceTopic);
        Assertions.assertTrue(
                srcEndAfterAll >= srcEndBeforeStart + 25,
                "Final end offset should advance by at least 25");

        CompletableFuture<Container.ExecResult> restoredJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.restoreJob(
                                        "/kafka/kafkasource_restore_with_latest_mode.conf",
                                        jobId,
                                        restoreVariables.toArray(new String[0]));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        awaitJobRunning(container, jobId);

        Awaitility.await()
                .pollInterval(2, SECONDS)
                .atMost(5, MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        15, countKafkaMessages(sinkTopic, restorePayload)));
        assertCommandSucceeded("Restored job cancellation", container.cancelJob(jobId));
        assertCommandSucceeded("Restored job", waitForJobResult(restoredJobFuture));
    }

    // ---------------------------- TIMESTAMP MODE -----------------------------

    @TestTemplate
    @DisabledOnContainer(
            type = {EngineType.SPARK, EngineType.FLINK},
            value = {})
    public void testSourceKafkaRestoreWithTimestampMode(TestContainer container)
            throws IOException, InterruptedException {

        String resourceSuffix = startModeTopic(container, "restore-timestamp");
        final String sourceTopic = resourceSuffix + "_source";
        final String sinkTopic = resourceSuffix + "_sink";
        final String consumerGroup = resourceSuffix + "_group";
        final String payload = "Seatunnel Restore Test Data Timestamp";
        final String jobId = "18696753645411";
        List<String> restoreVariables =
                buildKafkaRestoreVariables(sourceTopic, sinkTopic, consumerGroup);

        createKafkaTopic(sourceTopic);
        createKafkaTopic(sinkTopic);

        for (int i = 0; i < 20; i++) {
            producer.send(
                    new ProducerRecord<>(sourceTopic, ("key_" + i).getBytes(), payload.getBytes()));
        }
        producer.flush();

        long srcEndBeforeStart = endOffsetOnP0(sourceTopic);

        CompletableFuture<Container.ExecResult> firstJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/kafka/kafkasource_restore_with_timestamp_mode.conf",
                                        jobId,
                                        restoreVariables.toArray(new String[0]));
                            } catch (Exception e) {
                                log.error("First job execution exception", e);
                                throw new RuntimeException(e);
                            }
                        });

        awaitJobRunning(container, jobId);

        // Produce 10 records after job start.
        for (int i = 0; i < 10; i++) {
            producer.send(
                    new ProducerRecord<>(
                            sourceTopic,
                            ("key_additional_" + i).getBytes(),
                            (payload + "_additional").getBytes()));
        }
        producer.flush();

        // Keep original semantics: expected sink count depends on timestamp-based start
        // config.
        final long expectedSinkAfterFirstRun = srcEndBeforeStart + 10;
        Awaitility.await()
                .pollInterval(2, SECONDS)
                .atMost(2, MINUTES)
                .until(() -> visibleCountOnP0(sinkTopic) == expectedSinkAfterFirstRun);

        assertCommandSucceeded("Savepoint", container.savepointJob(jobId));
        assertCommandSucceeded("Initial job", waitForJobResult(firstJobFuture));

        // Append 15 more records after savepoint.
        for (int i = 0; i < 15; i++) {
            producer.send(
                    new ProducerRecord<>(
                            sourceTopic,
                            ("key_restore_" + i).getBytes(),
                            (payload + "_restore").getBytes()));
        }
        producer.flush();

        long srcEndAfterAll = endOffsetOnP0(sourceTopic);
        Assertions.assertTrue(
                srcEndAfterAll == srcEndBeforeStart + 25,
                "Final end offset should advance by at least 25");

        CompletableFuture<Container.ExecResult> restoredJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.restoreJob(
                                        "/kafka/kafkasource_restore_with_timestamp_mode.conf",
                                        jobId,
                                        restoreVariables.toArray(new String[0]));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        awaitJobRunning(container, jobId);

        Awaitility.await()
                .pollInterval(2, SECONDS)
                .atMost(5, MINUTES)
                .until(() -> visibleCountOnP0(sinkTopic) == expectedSinkAfterFirstRun + 15);
        assertCommandSucceeded("Restored job cancellation", container.cancelJob(jobId));
        assertCommandSucceeded("Restored job", waitForJobResult(restoredJobFuture));
    }

    // ------------------------- SPECIFIC OFFSETS MODE -------------------------

    @TestTemplate
    @DisabledOnContainer(
            type = {EngineType.SPARK, EngineType.FLINK},
            value = {})
    public void testSourceKafkaRestoreWithSpecificOffsetsMode(TestContainer container)
            throws IOException, InterruptedException {

        final String sourceTopic = "test_topic_restore_specific_offsets";
        String resourceSuffix = startModeTopic(container, "restore-specific-offsets");
        final String sinkTopic = resourceSuffix + "_sink";
        final String consumerGroup = resourceSuffix + "_group";
        final String payload = "Seatunnel Restore Test Data Specific Offsets";
        final String jobId = "18696753645412";
        List<String> restoreVariables =
                buildKafkaRestoreVariables(sourceTopic, sinkTopic, consumerGroup);

        // The specific_offsets config stores the source topic inside a map key, and current
        // variable replacement does not rewrite config keys. Recreate the fixed source topic
        // before each run so the test still gets isolated offsets without changing parser rules.
        recreateKafkaTopic(sourceTopic);
        createKafkaTopic(sinkTopic);

        for (int i = 0; i < 20; i++) {
            producer.send(
                    new ProducerRecord<>(sourceTopic, ("key_" + i).getBytes(), payload.getBytes()));
        }
        producer.flush();

        long srcEndBeforeStart = endOffsetOnP0(sourceTopic);

        CompletableFuture<Container.ExecResult> firstJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/kafka/kafkasource_restore_with_specific_offsets_mode.conf",
                                        jobId,
                                        restoreVariables.toArray(new String[0]));
                            } catch (Exception e) {
                                log.error("First job execution exception", e);
                                throw new RuntimeException(e);
                            }
                        });

        awaitJobRunning(container, jobId);

        // Produce 10 records after job start.
        for (int i = 0; i < 10; i++) {
            producer.send(
                    new ProducerRecord<>(
                            sourceTopic,
                            ("key_additional_" + i).getBytes(),
                            (payload + "_additional").getBytes()));
        }
        producer.flush();

        // Keep original semantics: expected sink count depends on explicit offset
        // config. -> 11
        final long expectedSinkAfterFirstRun = srcEndBeforeStart + 10;
        Awaitility.await()
                .pollInterval(2, SECONDS)
                .atMost(2, MINUTES)
                .until(() -> visibleCountOnP0(sinkTopic) == expectedSinkAfterFirstRun - 11);

        assertCommandSucceeded("Savepoint", container.savepointJob(jobId));
        assertCommandSucceeded("Initial job", waitForJobResult(firstJobFuture));

        // Append 15 more records after savepoint.
        for (int i = 0; i < 15; i++) {
            producer.send(
                    new ProducerRecord<>(
                            sourceTopic,
                            ("key_restore_" + i).getBytes(),
                            (payload + "_restore").getBytes()));
        }
        producer.flush();

        long srcEndAfterAll = endOffsetOnP0(sourceTopic);
        Assertions.assertTrue(
                srcEndAfterAll == srcEndBeforeStart + 25,
                "Final end offset should advance by at least 25");

        CompletableFuture<Container.ExecResult> restoredJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.restoreJob(
                                        "/kafka/kafkasource_restore_with_specific_offsets_mode.conf",
                                        jobId,
                                        restoreVariables.toArray(new String[0]));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        awaitJobRunning(container, jobId);

        Awaitility.await()
                .pollInterval(2, SECONDS)
                .atMost(5, MINUTES)
                .until(() -> visibleCountOnP0(sinkTopic) == expectedSinkAfterFirstRun + 15 - 11);
        assertCommandSucceeded("Restored job cancellation", container.cancelJob(jobId));
        assertCommandSucceeded("Restored job", waitForJobResult(restoredJobFuture));
    }

    private void awaitJobRunning(TestContainer container, String jobId) {
        Awaitility.await()
                .pollInterval(2, SECONDS)
                .atMost(1, MINUTES)
                .untilAsserted(
                        () -> Assertions.assertEquals("RUNNING", container.getJobStatus(jobId)));
    }

    /**
     * Wait for a streaming submit command to exit after savepoint or cancellation.
     *
     * <p>A bounded wait prevents a failed lifecycle transition from leaving the test thread blocked
     * indefinitely.
     */
    private Container.ExecResult waitForJobResult(
            CompletableFuture<Container.ExecResult> jobFuture) {
        try {
            return jobFuture.get(2, MINUTES);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while waiting for streaming job completion", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new AssertionError("Streaming job command did not complete successfully", e);
        }
    }

    /**
     * Give a streaming submit command a short startup window before the test publishes data that
     * must only be observed after initialization.
     */
    private void waitForStreamingJobStartup(CompletableFuture<Container.ExecResult> jobFuture) {
        try {
            jobFuture.get(15, SECONDS);
            throw new AssertionError("Streaming job finished before startup grace window elapsed");
        } catch (TimeoutException expected) {
            // Expected path: the job is still running and had time to initialize.
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while waiting for streaming job startup", e);
        } catch (ExecutionException e) {
            throw new AssertionError("Streaming job failed before startup grace window elapsed", e);
        }
    }

    /**
     * Publish a probe record and wait until it becomes visible on the sink topic so later
     * assertions only count business records emitted after the Kafka source is actively consuming.
     */
    private long awaitStreamingPipelineReady(
            String producerTopic, String consumerTopic, long sinkStartOffset, String probeData) {
        sendTextRecordAndWait(producerTopic, probeData);
        given().pollDelay(5, SECONDS)
                .pollInterval(5, SECONDS)
                .await()
                .atMost(2, MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        checkData(consumerTopic, sinkStartOffset, 1, probeData)));
        return endOffsetOnP0(consumerTopic);
    }

    /**
     * Assert that a lifecycle command completed successfully.
     *
     * <p>The command stderr is included so CI failures retain the container-side error context.
     */
    private void assertCommandSucceeded(String action, Container.ExecResult result) {
        Assertions.assertEquals(0, result.getExitCode(), action + " failed: " + result.getStderr());
    }

    /**
     * Get visible record count on partition-0: endOffset - beginningOffset (exclusive upper bound).
     */
    private long visibleCountOnP0(String topic) {
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(kafkaConsumerConfig())) {
            TopicPartition tp0 = new TopicPartition(topic, 0);
            c.assign(Collections.singletonList(tp0));
            long begin = c.beginningOffsets(Collections.singletonList(tp0)).get(tp0);
            long end = c.endOffsets(Collections.singletonList(tp0)).get(tp0);
            return end - begin;
        }
    }

    private long countKafkaMessages(String topic, String expectedValue) {
        return getKafkaConsumerListData(topic, 0).stream().filter(expectedValue::equals).count();
    }

    private long countKafkaMessagesContaining(String topic, String expectedValue) {
        return getKafkaConsumerListData(topic, 0).stream()
                .filter(value -> value.contains(expectedValue))
                .count();
    }

    /**
     * Gets the current end offset on partition-0.
     *
     * <p>The exactly-once assertions use this as the visible sink baseline.
     */
    private long endOffsetOnP0(String topic) {
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(kafkaConsumerConfig())) {
            TopicPartition tp0 = new TopicPartition(topic, 0);
            c.assign(Collections.singletonList(tp0));
            return c.endOffsets(Collections.singletonList(tp0)).get(tp0);
        }
    }

    @TestTemplate
    public void testSourceKafkaWithEndTimestamp(TestContainer container)
            throws IOException, InterruptedException {

        testKafkaWithEndTimestampToConsole(container);
    }

    @TestTemplate
    public void testSourceKafkaSkipPartition(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/kafka/kafkasource_timestamp_to_console_skip_partition.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testSourceKafkaTablesConfigsEarliestStartMode(TestContainer container)
            throws IOException, InterruptedException {
        String topic = startModeTopic(container, "earliest");
        createKafkaTopic(topic);
        generateSimpleJsonRecords(topic, 0, 10);

        Container.ExecResult execResult =
                container.executeJob(
                        "/kafka/kafkasource_tables_configs_start_mode_earliest_to_assert.conf",
                        Collections.singletonList("topic=" + topic));
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testSourceKafkaTablesConfigsLatestStartMode(TestContainer container)
            throws IOException, InterruptedException {
        String topic = startModeTopic(container, "latest");
        createKafkaTopic(topic);
        generateSimpleJsonRecords(topic, 0, 10);

        Container.ExecResult execResult =
                container.executeJob(
                        "/kafka/kafkasource_tables_configs_start_mode_latest_to_assert.conf",
                        Collections.singletonList("topic=" + topic));
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testSourceKafkaTablesConfigsGroupOffsetsStartMode(TestContainer container)
            throws IOException, InterruptedException {
        String topic = startModeTopic(container, "group_offsets");
        String consumerGroup = "SeaTunnel-Start-Mode-Tables-Group-Offsets";
        createKafkaTopic(topic);
        generateSimpleJsonRecords(topic, 0, 5);
        commitOffset(topic, consumerGroup);
        generateSimpleJsonRecords(topic, 5, 10);

        Container.ExecResult execResult =
                container.executeJob(
                        "/kafka/kafkasource_tables_configs_start_mode_group_offsets_to_assert.conf",
                        Collections.singletonList("topic=" + topic));
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testSourceKafkaTablesConfigsTimestampStartMode(TestContainer container)
            throws IOException, InterruptedException {
        String topic = startModeTopic(container, "timestamp");
        createKafkaTopic(topic);
        generateSimpleJsonRecordsWithTimestamp(topic, 0, 4, 1738395839000L);
        generateSimpleJsonRecordsWithTimestamp(topic, 4, 10, 1738395840000L);

        Container.ExecResult execResult =
                container.executeJob(
                        "/kafka/kafkasource_tables_configs_start_mode_timestamp_to_assert.conf",
                        Collections.singletonList("topic=" + topic));
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testSourceKafkaTablesConfigsSpecificOffsetsStartMode(TestContainer container)
            throws IOException, InterruptedException {
        String topic = fixedStartModeTopic(container, "specific_offsets");
        createKafkaTopic(topic);
        generateSimpleJsonRecords(topic, 0, 10);

        Container.ExecResult execResult =
                container.executeJob(
                        "/kafka/kafkasource_tables_configs_start_mode_specific_offsets_to_assert.conf",
                        Collections.singletonList("topic=" + topic));
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    private String fixedStartModeTopic(TestContainer container, String startMode) {
        return "test_topic_start_mode_"
                + container.identifier().name().toLowerCase(Locale.ROOT)
                + "_"
                + startMode;
    }

    private String startModeTopic(TestContainer container, String startMode) {
        return "test_topic_start_mode_"
                + container.identifier().name().toLowerCase(Locale.ROOT)
                + "_"
                + startMode
                + "_"
                + startModeTestSequence.incrementAndGet();
    }

    @TestTemplate
    public void testSourceKafkaStartConfig(TestContainer container)
            throws IOException, InterruptedException {
        DefaultSeaTunnelRowSerializer serializer =
                DefaultSeaTunnelRowSerializer.create(
                        "test_topic_group",
                        SEATUNNEL_ROW_TYPE,
                        DEFAULT_FORMAT,
                        DEFAULT_FIELD_DELIMITER,
                        null);
        generateTestData(row -> serializer.serializeRow(row), 0, 10);
        commitOffset("test_topic_group", "SeaTunnel-Consumer-Group-Offset");
        generateTestData(row -> serializer.serializeRow(row), 100, 150);
        testKafkaGroupOffsetsToConsole(container);
    }

    private void generateSimpleJsonRecords(String topic, int startInclusive, int endExclusive) {
        generateSimpleJsonRecordsWithTimestamp(topic, startInclusive, endExclusive, null);
    }

    private void generateSimpleJsonRecordsWithTimestamp(
            String topic, int startInclusive, int endExclusive, Long timestamp) {
        try {
            for (int i = startInclusive; i < endExclusive; i++) {
                byte[] value = ("{\"id\":" + i + "}").getBytes(StandardCharsets.UTF_8);
                ProducerRecord<byte[], byte[]> record =
                        timestamp == null
                                ? new ProducerRecord<>(topic, null, value)
                                : new ProducerRecord<>(topic, null, timestamp, null, value);
                producer.send(record).get();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while writing Kafka records to " + topic, e);
        } catch (Exception e) {
            throw new RuntimeException("Failed to write Kafka start mode records to " + topic, e);
        } finally {
            producer.flush();
        }
    }

    public void commitOffset(String topic, String groupId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class.getName());
        props.put(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(topic));
        try {
            consumer.poll(Duration.ofSeconds(60));
            consumer.commitSync();
        } finally {
            consumer.close();
        }
    }

    public void commitOffset(String topic, String groupId, long offset) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class.getName());
        props.put(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        TopicPartition tp0 = new TopicPartition(topic, 0);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            consumer.assign(Collections.singletonList(tp0));
            consumer.commitSync(Collections.singletonMap(tp0, new OffsetAndMetadata(offset)));
        }
    }

    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "flink and spark won't commit offset when batch job finished")
    @TestTemplate
    public void testSourceKafkaStartConfigWithCommitOffset(TestContainer container)
            throws Exception {
        DefaultSeaTunnelRowSerializer serializer =
                DefaultSeaTunnelRowSerializer.create(
                        "test_topic_group_with_commit_offset",
                        SEATUNNEL_ROW_TYPE,
                        DEFAULT_FORMAT,
                        DEFAULT_FIELD_DELIMITER,
                        null);
        generateTestData(row -> serializer.serializeRow(row), 0, 100);
        testKafkaGroupOffsetsToConsoleWithCommitOffset(container);
    }

    @TestTemplate
    @DisabledOnContainer(value = {TestContainerId.SPARK_2_4})
    public void testFakeSourceToKafkaAvroFormat(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/avro/fake_source_to_kafka_avro_format.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
        String[] subField = {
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
            "c_bytes",
            "c_date",
            "c_decimal",
            "c_timestamp"
        };
        SeaTunnelDataType<?>[] subFieldTypes = {
            new MapType<>(BasicType.STRING_TYPE, BasicType.STRING_TYPE),
            ArrayType.INT_ARRAY_TYPE,
            BasicType.STRING_TYPE,
            BasicType.BOOLEAN_TYPE,
            BasicType.BYTE_TYPE,
            BasicType.SHORT_TYPE,
            BasicType.INT_TYPE,
            BasicType.LONG_TYPE,
            BasicType.FLOAT_TYPE,
            BasicType.DOUBLE_TYPE,
            PrimitiveByteArrayType.INSTANCE,
            LocalTimeType.LOCAL_DATE_TYPE,
            new DecimalType(38, 18),
            LocalTimeType.LOCAL_DATE_TIME_TYPE
        };
        SeaTunnelRowType subRow = new SeaTunnelRowType(subField, subFieldTypes);
        String[] fieldNames = {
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
            "c_bytes",
            "c_date",
            "c_decimal",
            "c_timestamp",
            "c_row"
        };
        SeaTunnelDataType<?>[] fieldTypes = {
            new MapType<>(BasicType.STRING_TYPE, BasicType.STRING_TYPE),
            ArrayType.INT_ARRAY_TYPE,
            BasicType.STRING_TYPE,
            BasicType.BOOLEAN_TYPE,
            BasicType.BYTE_TYPE,
            BasicType.SHORT_TYPE,
            BasicType.INT_TYPE,
            BasicType.LONG_TYPE,
            BasicType.FLOAT_TYPE,
            BasicType.DOUBLE_TYPE,
            PrimitiveByteArrayType.INSTANCE,
            LocalTimeType.LOCAL_DATE_TYPE,
            new DecimalType(38, 18),
            LocalTimeType.LOCAL_DATE_TIME_TYPE,
            subRow
        };
        SeaTunnelRowType fake_source_row_type = new SeaTunnelRowType(fieldNames, fieldTypes);
        CatalogTable catalogTable =
                CatalogTableUtil.getCatalogTable("", "", "", "test", fake_source_row_type);
        AvroDeserializationSchema avroDeserializationSchema =
                new AvroDeserializationSchema(catalogTable);
        List<SeaTunnelRow> kafkaSTRow =
                getKafkaSTRow(
                        "test_avro_topic_fake_source",
                        value -> {
                            try {
                                return avroDeserializationSchema.deserialize(value);
                            } catch (IOException e) {
                                throw new RuntimeException(e);
                            }
                        });
        Assertions.assertEquals(90, kafkaSTRow.size());
        kafkaSTRow.forEach(
                row -> {
                    Assertions.assertInstanceOf(Map.class, row.getField(0));
                    Assertions.assertInstanceOf(Integer[].class, row.getField(1));
                    Assertions.assertInstanceOf(String.class, row.getField(2));
                    Assertions.assertEquals("fake_source_avro", row.getField(2).toString());
                    Assertions.assertInstanceOf(Boolean.class, row.getField(3));
                    Assertions.assertInstanceOf(Byte.class, row.getField(4));
                    Assertions.assertInstanceOf(Short.class, row.getField(5));
                    Assertions.assertInstanceOf(Integer.class, row.getField(6));
                    Assertions.assertInstanceOf(Long.class, row.getField(7));
                    Assertions.assertInstanceOf(Float.class, row.getField(8));
                    Assertions.assertInstanceOf(Double.class, row.getField(9));
                    Assertions.assertInstanceOf(byte[].class, row.getField(10));
                    Assertions.assertInstanceOf(LocalDate.class, row.getField(11));
                    Assertions.assertInstanceOf(BigDecimal.class, row.getField(12));
                    Assertions.assertInstanceOf(LocalDateTime.class, row.getField(13));
                    Assertions.assertInstanceOf(SeaTunnelRow.class, row.getField(14));
                });
    }

    @TestTemplate
    @DisabledOnContainer(value = {TestContainerId.SPARK_2_4})
    public void testKafkaAvroToAssert(TestContainer container)
            throws IOException, InterruptedException {
        DefaultSeaTunnelRowSerializer serializer =
                DefaultSeaTunnelRowSerializer.create(
                        "test_avro_topic",
                        SEATUNNEL_ROW_TYPE,
                        MessageFormat.AVRO,
                        DEFAULT_FIELD_DELIMITER,
                        null);
        int start = 0;
        int end = 100;
        generateTestData(row -> serializer.serializeRow(row), start, end);
        Container.ExecResult execResult = container.executeJob("/avro/kafka_avro_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        CatalogTable catalogTable =
                CatalogTableUtil.getCatalogTable("", "", "", "test", SEATUNNEL_ROW_TYPE);

        AvroDeserializationSchema avroDeserializationSchema =
                new AvroDeserializationSchema(catalogTable);
        List<SeaTunnelRow> kafkaSTRow =
                getKafkaSTRow(
                        "test_avro_topic",
                        value -> {
                            try {
                                return avroDeserializationSchema.deserialize(value);
                            } catch (IOException e) {
                                throw new RuntimeException(e);
                            }
                        });
        Assertions.assertEquals(100, kafkaSTRow.size());
        kafkaSTRow.forEach(
                row -> {
                    Assertions.assertTrue(
                            (long) row.getField(0) >= start && (long) row.getField(0) < end);
                    Assertions.assertEquals(
                            Collections.singletonMap("key", Short.parseShort("1")),
                            (Map<String, Short>) row.getField(1));
                    Assertions.assertArrayEquals(
                            new Byte[] {Byte.parseByte("1")}, (Byte[]) row.getField(2));
                    Assertions.assertEquals("string", row.getField(3).toString());
                    Assertions.assertEquals(false, row.getField(4));
                    Assertions.assertEquals(Byte.parseByte("1"), row.getField(5));
                    Assertions.assertEquals(Short.parseShort("1"), row.getField(6));
                    Assertions.assertEquals(Integer.parseInt("1"), row.getField(7));
                    Assertions.assertEquals(Long.parseLong("1"), row.getField(8));
                    Assertions.assertEquals(Float.parseFloat("1.1"), row.getField(9));
                    Assertions.assertEquals(Double.parseDouble("1.1"), row.getField(10));
                    Assertions.assertEquals(BigDecimal.valueOf(11, 1), row.getField(11));
                    Assertions.assertArrayEquals("test".getBytes(), (byte[]) row.getField(12));
                    Assertions.assertEquals(LocalDate.of(2024, 1, 1), row.getField(13));
                    Assertions.assertEquals(
                            LocalDateTime.of(2024, 1, 1, 12, 59, 23), row.getField(14));
                });
    }

    /**
     * Row type of the opt-in nullable ROW round trip: a scalar id, a scalar string, and a ROW field
     * that itself holds a nested ROW. The nesting lets the test cover a null ROW field and a null
     * ROW two levels deep, both of which the default Avro layout cannot represent.
     */
    private static final SeaTunnelRowType AVRO_NULLABLE_ROW_TYPE =
            new SeaTunnelRowType(
                    new String[] {"id", "c_string", "c_row"},
                    new SeaTunnelDataType<?>[] {
                        BasicType.LONG_TYPE,
                        BasicType.STRING_TYPE,
                        new SeaTunnelRowType(
                                new String[] {"c_int", "c_sub_row"},
                                new SeaTunnelDataType<?>[] {
                                    BasicType.INT_TYPE,
                                    new SeaTunnelRowType(
                                            new String[] {"c_string"},
                                            new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE})
                                })
                    });

    /**
     * Round-trips the opt-in nullable ROW layout through the Kafka source and the Kafka sink.
     *
     * <p>The messages on the source topic are written by the test itself with {@code
     * avro_row_nullable = true}, one of them with a null ROW field and one with a null ROW nested
     * two levels deep. Both connectors have to honour the option for the job to succeed: the source
     * cannot decode the nullable layout without it, and the sink cannot re-encode a null ROW
     * without it, so the exit code plus the decoded values are the assertion.
     *
     * <p>Both topics carry the engine container name because the engine containers of one run share
     * the broker: a topic reused across engines would already hold the rows of the previous engine
     * when the next one starts.
     */
    @TestTemplate
    @DisabledOnContainer(value = {TestContainerId.SPARK_2_4})
    public void testKafkaAvroNullableRowRoundTrip(TestContainer container)
            throws IOException, InterruptedException {
        String sourceTopic = avroNullableRowTopic(container, "source");
        String sinkTopic = avroNullableRowTopic(container, "sink");
        createKafkaTopic(sourceTopic);
        createKafkaTopic(sinkTopic);
        produceNullableRowAvroData(sourceTopic);

        Container.ExecResult execResult =
                container.executeJob(
                        "/avro/kafka_avro_nullable_row_to_kafka.conf",
                        Arrays.asList("source_topic=" + sourceTopic, "sink_topic=" + sinkTopic));
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        CatalogTable catalogTable =
                CatalogTableUtil.getCatalogTable("", "", "", "test", AVRO_NULLABLE_ROW_TYPE);
        AvroDeserializationSchema avroDeserializationSchema =
                new AvroDeserializationSchema(catalogTable, null, false, true);
        List<SeaTunnelRow> rows =
                getKafkaSTRow(
                        sinkTopic,
                        value -> {
                            try {
                                return avroDeserializationSchema.deserialize(value);
                            } catch (IOException e) {
                                throw new RuntimeException(e);
                            }
                        });
        Assertions.assertEquals(5, rows.size());
        // Rows are compared by id: the assertions below must not depend on delivery order.
        rows.sort(Comparator.comparingLong(row -> (Long) row.getField(0)));

        SeaTunnelRow rowWithNullRow = rows.get(0);
        Assertions.assertEquals(1L, rowWithNullRow.getField(0));
        Assertions.assertEquals("row-1", rowWithNullRow.getField(1));
        Assertions.assertNull(rowWithNullRow.getField(2));

        SeaTunnelRow rowWithNullNestedRow = rows.get(1);
        Assertions.assertEquals(2L, rowWithNullNestedRow.getField(0));
        SeaTunnelRow nestedRow = (SeaTunnelRow) rowWithNullNestedRow.getField(2);
        Assertions.assertEquals(2, nestedRow.getField(0));
        Assertions.assertNull(nestedRow.getField(1));

        SeaTunnelRow rowWithPresentRow = rows.get(2);
        Assertions.assertEquals(3L, rowWithPresentRow.getField(0));
        SeaTunnelRow presentRow = (SeaTunnelRow) rowWithPresentRow.getField(2);
        Assertions.assertEquals(3, presentRow.getField(0));
        SeaTunnelRow presentNestedRow = (SeaTunnelRow) presentRow.getField(1);
        Assertions.assertEquals("nested", presentNestedRow.getField(0));

        SeaTunnelRow updatedRow = (SeaTunnelRow) rows.get(3).getField(2);
        Assertions.assertEquals(4, updatedRow.getField(0));
        Assertions.assertEquals("updated", ((SeaTunnelRow) updatedRow.getField(1)).getField(0));
        Assertions.assertEquals(5L, rows.get(4).getField(0));
        Assertions.assertNull(rows.get(4).getField(2));
    }

    private String avroNullableRowTopic(TestContainer container, String role) {
        return "test_avro_nullable_row_"
                + role
                + "_"
                + container.identifier().name().toLowerCase(Locale.ROOT);
    }

    private void produceNullableRowAvroData(String sourceTopic) {
        AvroSerializationSchema serializationSchema =
                new AvroSerializationSchema(AVRO_NULLABLE_ROW_TYPE, true);
        List<SeaTunnelRow> rows = new ArrayList<>();
        rows.add(new SeaTunnelRow(new Object[] {1L, "row-1", null}));
        rows.add(
                new SeaTunnelRow(
                        new Object[] {2L, "row-2", new SeaTunnelRow(new Object[] {2, null})}));
        rows.add(
                new SeaTunnelRow(
                        new Object[] {
                            3L,
                            "row-3",
                            new SeaTunnelRow(
                                    new Object[] {3, new SeaTunnelRow(new Object[] {"nested"})})
                        }));
        rows.add(
                new SeaTunnelRow(
                        new Object[] {
                            4L,
                            "row-4",
                            new SeaTunnelRow(
                                    new Object[] {4, new SeaTunnelRow(new Object[] {"updated"})})
                        }));
        rows.add(new SeaTunnelRow(new Object[] {5L, "row-5", null}));
        for (SeaTunnelRow row : rows) {
            try {
                producer.send(new ProducerRecord<>(sourceTopic, serializationSchema.serialize(row)))
                        .get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while producing Avro test data", e);
            } catch (ExecutionException e) {
                throw new IllegalStateException("Failed to produce Avro test data", e);
            }
        }
        producer.flush();
    }

    @TestTemplate
    @DisabledOnContainer(value = {TestContainerId.SPARK_2_4})
    public void testKafkaAvroTombstoneToAssert(TestContainer container)
            throws IOException, InterruptedException, ExecutionException {
        // The Kafka broker is shared across all engine variants in this class, so this test
        // needs its own topic. With a fixed name every later template run would also read the
        // records written by the earlier ones and trip the exact-100-row assertion.
        String topic = startModeTopic(container, "avro-tombstone");
        createKafkaTopic(topic);

        DefaultSeaTunnelRowSerializer serializer =
                DefaultSeaTunnelRowSerializer.create(
                        topic,
                        SEATUNNEL_ROW_TYPE,
                        MessageFormat.AVRO,
                        DEFAULT_FIELD_DELIMITER,
                        null);

        // A tombstone in the middle of the topic. The reader has to carry on past the
        // record that has no value, so all 100 real records must still arrive. Leaving the
        // offset on the tombstone would make it be replayed after every restart instead.
        generateTestData(row -> serializer.serializeRow(row), 0, 50);
        producer.send(
                        new ProducerRecord<>(
                                topic, "tombstone-key".getBytes(StandardCharsets.UTF_8), null))
                .get();
        generateTestData(row -> serializer.serializeRow(row), 50, 100);

        Container.ExecResult execResult =
                container.executeJob(
                        "/avro/kafka_avro_tombstone_to_assert.conf",
                        Collections.singletonList("topic=" + topic));
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testFakeSourceToKafkaProtobufFormat(TestContainer container)
            throws IOException, InterruptedException, URISyntaxException {

        // Execute the job and verify the exit code
        Container.ExecResult execResult =
                container.executeJob("/protobuf/fake_to_kafka_protobuf.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        // Define the SeaTunnelRowType for the address field
        SeaTunnelRowType addressType =
                new SeaTunnelRowType(
                        new String[] {"city", "state", "street"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.STRING_TYPE, BasicType.STRING_TYPE, BasicType.STRING_TYPE
                        });

        // Define the SeaTunnelRowType for the main schema
        SeaTunnelRowType seaTunnelRowType =
                new SeaTunnelRowType(
                        new String[] {
                            "c_int32",
                            "c_int64",
                            "c_float",
                            "c_double",
                            "c_bool",
                            "c_string",
                            "c_bytes",
                            "Address",
                            "attributes",
                            "phone_numbers"
                        },
                        new SeaTunnelDataType<?>[] {
                            BasicType.INT_TYPE,
                            BasicType.LONG_TYPE,
                            BasicType.FLOAT_TYPE,
                            BasicType.DOUBLE_TYPE,
                            BasicType.BOOLEAN_TYPE,
                            BasicType.STRING_TYPE,
                            PrimitiveByteArrayType.INSTANCE,
                            addressType,
                            new MapType<>(BasicType.STRING_TYPE, BasicType.FLOAT_TYPE),
                            ArrayType.STRING_ARRAY_TYPE
                        });

        // Parse the configuration file
        String path = getTestConfigFile("/protobuf/fake_to_kafka_protobuf.conf");
        Config config = ConfigFactory.parseFile(new File(path));
        Config sinkConfig = config.getConfigList("sink").get(0);

        // Prepare the schema properties
        Map<String, String> schemaProperties = new HashMap<>();
        schemaProperties.put(
                "protobuf_message_name", sinkConfig.getString("protobuf_message_name"));
        schemaProperties.put("protobuf_schema", sinkConfig.getString("protobuf_schema"));

        // Build the table schema based on SeaTunnelRowType
        TableSchema schema =
                TableSchema.builder()
                        .columns(
                                Arrays.asList(
                                        IntStream.range(0, seaTunnelRowType.getTotalFields())
                                                .mapToObj(
                                                        i ->
                                                                PhysicalColumn.of(
                                                                        seaTunnelRowType
                                                                                .getFieldName(i),
                                                                        seaTunnelRowType
                                                                                .getFieldType(i),
                                                                        0,
                                                                        true,
                                                                        null,
                                                                        null))
                                                .toArray(PhysicalColumn[]::new)))
                        .build();

        // Create the catalog table
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("", "", "", "test"),
                        schema,
                        schemaProperties,
                        Collections.emptyList(),
                        "It is converted from RowType and only has column information.");

        // Initialize the Protobuf deserialization schema
        ProtobufDeserializationSchema deserializationSchema =
                new ProtobufDeserializationSchema(catalogTable);

        // Retrieve and verify Kafka rows
        List<SeaTunnelRow> kafkaRows =
                getKafkaSTRow(
                        "test_protobuf_topic_fake_source",
                        value -> {
                            try {
                                return deserializationSchema.deserialize(value);
                            } catch (IOException e) {
                                throw new RuntimeException(e);
                            }
                        });

        Assertions.assertEquals(16, kafkaRows.size());

        // Validate the contents of each row
        kafkaRows.forEach(
                row -> {
                    Assertions.assertInstanceOf(Integer.class, row.getField(0));
                    Assertions.assertInstanceOf(Long.class, row.getField(1));
                    Assertions.assertInstanceOf(Float.class, row.getField(2));
                    Assertions.assertInstanceOf(Double.class, row.getField(3));
                    Assertions.assertInstanceOf(Boolean.class, row.getField(4));
                    Assertions.assertInstanceOf(String.class, row.getField(5));
                    Assertions.assertInstanceOf(byte[].class, row.getField(6));
                    Assertions.assertInstanceOf(SeaTunnelRow.class, row.getField(7));
                    Assertions.assertInstanceOf(Map.class, row.getField(8));
                    Assertions.assertInstanceOf(String[].class, row.getField(9));
                });
    }

    @TestTemplate
    public void testKafkaProtobufToAssert(TestContainer container)
            throws IOException, InterruptedException, URISyntaxException {

        String confFile = "/protobuf/kafka_protobuf_to_assert.conf";
        String path = getTestConfigFile(confFile);
        Config config = ConfigFactory.parseFile(new File(path));
        Config sinkConfig = config.getConfigList("source").get(0);
        ReadonlyConfig readonlyConfig = ReadonlyConfig.fromConfig(sinkConfig);
        SeaTunnelRowType seaTunnelRowType = buildSeaTunnelRowType();

        // Prepare schema properties
        Map<String, String> schemaProperties = new HashMap<>();
        schemaProperties.put(
                "protobuf_message_name", sinkConfig.getString("protobuf_message_name"));
        schemaProperties.put("protobuf_schema", sinkConfig.getString("protobuf_schema"));

        // Build the table schema
        TableSchema schema =
                TableSchema.builder()
                        .columns(
                                Arrays.asList(
                                        IntStream.range(0, seaTunnelRowType.getTotalFields())
                                                .mapToObj(
                                                        i ->
                                                                PhysicalColumn.of(
                                                                        seaTunnelRowType
                                                                                .getFieldName(i),
                                                                        seaTunnelRowType
                                                                                .getFieldType(i),
                                                                        0,
                                                                        true,
                                                                        null,
                                                                        null))
                                                .toArray(PhysicalColumn[]::new)))
                        .build();

        // Create catalog table
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("", "", "", "test"),
                        schema,
                        schemaProperties,
                        Collections.emptyList(),
                        "It is converted from RowType and only has column information.");

        // Initialize the Protobuf deserialization schema
        ProtobufDeserializationSchema deserializationSchema =
                new ProtobufDeserializationSchema(catalogTable);

        DefaultSeaTunnelRowSerializer serializer =
                getDefaultSeaTunnelRowSerializer(
                        "test_protobuf_topic_fake_source", seaTunnelRowType, readonlyConfig);

        sendData(serializer);

        // Execute the job and validate
        Container.ExecResult execResult = container.executeJob(confFile);
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        // Retrieve and verify Kafka rows
        List<SeaTunnelRow> kafkaSTRow =
                getKafkaSTRow(
                        "test_protobuf_topic_fake_source",
                        value -> {
                            try {
                                return deserializationSchema.deserialize(value);
                            } catch (IOException e) {
                                throw new RuntimeException("Error deserializing Kafka message", e);
                            }
                        });

        // Prepare expected values for assertions
        SeaTunnelRow expectedAddress = new SeaTunnelRow(3);
        expectedAddress.setField(0, "city_value");
        expectedAddress.setField(1, "state_value");
        expectedAddress.setField(2, "street_value");

        Map<String, Float> expectedAttributesMap = new HashMap<>();
        expectedAttributesMap.put("k1", 0.1F);
        expectedAttributesMap.put("k2", 2.3F);

        String[] expectedPhoneNumbers = {"1", "2"};

        // Assertions
        Assertions.assertEquals(20, kafkaSTRow.size());
        kafkaSTRow.forEach(
                row -> {
                    Assertions.assertAll(
                            "Verify row fields",
                            () -> Assertions.assertEquals(123, (int) row.getField(0)),
                            () -> Assertions.assertEquals(123123123123L, (long) row.getField(1)),
                            () -> Assertions.assertEquals(0.123f, (float) row.getField(2)),
                            () -> Assertions.assertEquals(0.123d, (double) row.getField(3)),
                            () -> Assertions.assertFalse((boolean) row.getField(4)),
                            () -> Assertions.assertEquals("test data", row.getField(5).toString()),
                            () ->
                                    Assertions.assertArrayEquals(
                                            new byte[] {1, 2, 3}, (byte[]) row.getField(6)),
                            () -> Assertions.assertEquals(expectedAddress, row.getField(7)),
                            () -> Assertions.assertEquals(expectedAttributesMap, row.getField(8)),
                            () ->
                                    Assertions.assertArrayEquals(
                                            expectedPhoneNumbers, (String[]) row.getField(9)));
                });
    }

    @TestTemplate
    @DisabledOnContainer(
            type = {EngineType.SPARK, EngineType.FLINK},
            value = {})
    public void testRestoreKafkaToKafkaExactlyOnceOnStreaming(TestContainer container)
            throws InterruptedException, IOException {
        String resourceSuffix = Long.toUnsignedString(System.nanoTime());
        String producerTopic = "kafka_topic_exactly_once_source_" + resourceSuffix;
        String consumerTopic = "kafka_topic_exactly_once_sink_" + resourceSuffix;
        String consumerGroup = "test_exactly_once_" + resourceSuffix;
        List<String> initialVariables =
                new ArrayList<>(
                        buildExactlyOnceStreamingVariables(
                                producerTopic, consumerTopic, consumerGroup));
        initialVariables.add("parallelism=3");
        List<String> restoredVariables =
                new ArrayList<>(
                        buildExactlyOnceStreamingVariables(
                                producerTopic, consumerTopic, consumerGroup));
        restoredVariables.add("parallelism=2");
        createKafkaTopic(producerTopic, 3);
        createKafkaTopic(consumerTopic);
        final String jobId = Long.toUnsignedString(System.nanoTime());
        long sinkStartOffset = endOffsetOnP0(consumerTopic);
        Set<String> initialValues = new HashSet<>();
        for (int i = 0; i < 12; i++) {
            String value = "Seatunnel Exactly Once Example-" + i;
            initialValues.add(value);
            sendTextRecordAndWait(producerTopic, i % 3, value);
        }
        // async execute
        CompletableFuture<Container.ExecResult> initialJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/kafka/kafka_to_kafka_exactly_once_streaming.conf",
                                        jobId,
                                        initialVariables.toArray(new String[0]));
                            } catch (Exception e) {
                                log.error("Commit task exception :" + e.getMessage());
                                throw new RuntimeException(e);
                            }
                        });
        awaitJobRunning(container, jobId);
        waitForStreamingJobStartup(initialJobFuture);
        // wait for data written to kafka
        given().pollInterval(5, SECONDS)
                .await()
                .atMost(5, MINUTES)
                .untilAsserted(
                        () ->
                                assertCommittedValuesExactlyOnce(
                                        consumerTopic, sinkStartOffset, initialValues));

        // Savepoint the running job (so restore should continue from this position).
        assertCommandSucceeded("Savepoint", container.savepointJob(jobId));
        assertCommandSucceeded("Initial job", waitForJobResult(initialJobFuture));

        long restoreStartOffset = endOffsetOnP0(consumerTopic);
        Set<String> restoredValues = new HashSet<>();
        for (int i = 0; i < 12; i++) {
            String value = "Seatunnel Exactly Once Example Restore-" + i;
            restoredValues.add(value);
            sendTextRecordAndWait(producerTopic, i % 3, value);
        }

        CompletableFuture<Container.ExecResult> restoredJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.restoreJob(
                                        "/kafka/kafka_to_kafka_exactly_once_streaming.conf",
                                        jobId,
                                        restoredVariables.toArray(new String[0]));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        awaitJobRunning(container, jobId);
        waitForStreamingJobStartup(restoredJobFuture);

        given().pollInterval(5, SECONDS)
                .await()
                .atMost(10, MINUTES)
                .untilAsserted(
                        () ->
                                assertCommittedValuesExactlyOnce(
                                        consumerTopic, restoreStartOffset, restoredValues));
        assertCommandSucceeded("Restored job cancellation", container.cancelJob(jobId));
        assertCommandSucceeded("Restored job", waitForJobResult(restoredJobFuture));
    }

    /** Requires each expected value exactly once, and nothing else, after the start offset. */
    private void assertCommittedValuesExactlyOnce(
            String topicName, long startOffset, Set<String> expectedValues) {
        List<String> actual = getKafkaConsumerListData(topicName, startOffset);
        Assertions.assertEquals(
                expectedValues,
                new HashSet<>(actual),
                "Every source record must be visible to read_committed");
        Assertions.assertEquals(
                expectedValues.size(), actual.size(), "No source record may be duplicated");
    }

    /**
     * Regression guard for issue #11534: under EXACTLY_ONCE semantics a checkpoint could capture
     * the transaction state before the first record's asynchronous send had registered its
     * partitions with the broker, causing the committer to skip EndTxn and drop that record
     * permanently. The checkData assertion below fails on both a lost record (matched &lt; 10) and
     * a duplicate (matched &gt; 10), so it exercises the exactly-once guarantee in both directions
     * once the send is flushed before the transaction state is captured in
     * KafkaTransactionSender#prepareCommit.
     */
    @TestTemplate
    @DisabledOnContainer(
            type = EngineType.SPARK,
            value = {})
    public void testKafkaToKafkaExactlyOnceOnStreaming(TestContainer container) {
        String resourceSuffix = Long.toUnsignedString(System.nanoTime());
        String producerTopic = "kafka_topic_exactly_once_source_" + resourceSuffix;
        String consumerTopic = "kafka_topic_exactly_once_sink_" + resourceSuffix;
        String consumerGroup = "test_exactly_once_" + resourceSuffix;
        List<String> exactlyOnceVariables =
                buildExactlyOnceStreamingVariables(producerTopic, consumerTopic, consumerGroup);
        createKafkaTopic(producerTopic);
        createKafkaTopic(consumerTopic);
        String sourceData = "Seatunnel Exactly Once Example";
        String readinessProbeData = sourceData + "-probe-" + resourceSuffix;
        long sinkStartOffset = endOffsetOnP0(consumerTopic);

        // async execute
        CompletableFuture<Container.ExecResult> jobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/kafka/kafka_to_kafka_exactly_once_streaming.conf",
                                        exactlyOnceVariables);
                            } catch (Exception e) {
                                log.error("Commit task exception :" + e.getMessage());
                                throw new RuntimeException(e);
                            }
                        });
        waitForStreamingJobStartup(jobFuture);
        long sinkDataStartOffset =
                awaitStreamingPipelineReady(
                        producerTopic, consumerTopic, sinkStartOffset, readinessProbeData);
        for (int i = 0; i < 10; i++) {
            sendTextRecordAndWait(producerTopic, sourceData);
        }
        // wait for data written to kafka
        given().pollDelay(10, SECONDS)
                .pollInterval(5, SECONDS)
                .await()
                .atMost(5, MINUTES)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(
                                    checkData(consumerTopic, sinkDataStartOffset, 10, sourceData));
                        });
    }

    @TestTemplate
    public void shouldWriteEveryRecordWithParallelExactlyOnceWriters(TestContainer container)
            throws Exception {
        // SeaTunnel-13044: both nonempty writers share one configured transaction prefix.
        String suffix = Long.toUnsignedString(System.nanoTime());
        String sourceTopic = "parallel_exactly_once_source_" + suffix;
        String sinkTopic = "parallel_exactly_once_sink_" + suffix;
        createKafkaTopic(sourceTopic, 2);
        createKafkaTopic(sinkTopic);
        Set<String> expected = new HashSet<>();
        for (int i = 0; i < 100; i++) {
            String value = "record-" + i;
            expected.add(value);
            producer.send(
                            new ProducerRecord<>(
                                    sourceTopic,
                                    i % 2,
                                    null,
                                    value.getBytes(StandardCharsets.UTF_8)))
                    .get();
        }

        Container.ExecResult result =
                container.executeJob(
                        "/kafka/kafka_to_kafka_parallel_exactly_once_batch.conf",
                        Arrays.asList(
                                "sourceTopic=" + sourceTopic,
                                "sinkTopic=" + sinkTopic,
                                "transactionPrefix=parallel-exactly-once-" + suffix));

        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        Awaitility.await()
                .atMost(Duration.ofMinutes(2))
                .untilAsserted(
                        () -> {
                            List<String> actual = getKafkaConsumerListData(sinkTopic, 0);
                            Assertions.assertEquals(
                                    expected,
                                    new HashSet<>(actual),
                                    "Every source record must be visible to read_committed");
                            Assertions.assertEquals(
                                    expected.size(),
                                    actual.size(),
                                    "No source record may be duplicated");
                        });
    }

    @Test
    public void shouldKeepFreshWriterTransactionInitializationBounded() throws Exception {
        String suffix = Long.toUnsignedString(System.nanoTime());
        String topic = "bounded_fresh_writer_transactions_" + suffix;
        String transactionPrefix = "bounded-fresh-writer-" + suffix;
        createKafkaTopic(topic);

        KafkaSink sink = createExactlyOnceSink(topic, transactionPrefix);
        DefaultSinkWriterContext context = new DefaultSinkWriterContext("bounded-writer", 0, 1);
        String expectedTransactionId = null;
        for (int attempt = 0; attempt < 5; attempt++) {
            SinkWriter<SeaTunnelRow, KafkaCommitInfo, KafkaSinkState> writer =
                    sink.createWriter(context);
            try {
                String transactionId = writer.prepareCommit().orElseThrow().getTransactionId();
                if (expectedTransactionId == null) {
                    expectedTransactionId = transactionId;
                } else {
                    Assertions.assertEquals(
                            expectedTransactionId,
                            transactionId,
                            "A stateless retry must reuse sequence one");
                }
            } finally {
                writer.close();
            }
        }

        String writerPrefix =
                expectedTransactionId.substring(0, expectedTransactionId.lastIndexOf('-'));
        String expectedId = expectedTransactionId;
        try (AdminClient adminClient = createKafkaAdmin()) {
            Awaitility.await()
                    .atMost(Duration.ofSeconds(30))
                    .untilAsserted(
                            () -> {
                                Set<String> initializedIds =
                                        adminClient.listTransactions().all().get(30, SECONDS)
                                                .stream()
                                                .map(TransactionListing::transactionalId)
                                                .filter(id -> id.startsWith(writerPrefix + "-"))
                                                .collect(Collectors.toSet());
                                Assertions.assertEquals(
                                        Collections.singleton(expectedId),
                                        initializedIds,
                                        "Repeated fresh writers must not initialize an ever-growing ID history");
                            });
        }
    }

    @Test
    public void shouldFenceAbandonedAttemptWithStableIndex() throws Exception {
        String suffix = Long.toUnsignedString(System.nanoTime());
        String topic = "stable_index_retry_" + suffix;
        createKafkaTopic(topic);
        KafkaSink sink = createExactlyOnceSink(topic, "stable-index-" + suffix);
        SinkWriter.Context firstContext =
                new DefaultSinkWriterContext("retry", 99, 1) {
                    @Override
                    public int getStableSubtaskIndex() {
                        return 0;
                    }
                };
        SinkWriter.Context retryContext =
                new DefaultSinkWriterContext("retry", 100, 1) {
                    @Override
                    public int getStableSubtaskIndex() {
                        return 0;
                    }
                };
        String abandonedId;
        SinkWriter<SeaTunnelRow, KafkaCommitInfo, KafkaSinkState> first =
                sink.createWriter(firstContext);
        try {
            abandonedId = first.prepareCommit().orElseThrow().getTransactionId();
        } finally {
            first.close();
        }
        String abandonedValue = "abandoned-" + suffix;
        String visibleValue = "visible-" + suffix;
        try (KafkaProducer<byte[], byte[]> abandoned =
                new KafkaProducer<>(transactionalProducerProperties(abandonedId))) {
            abandoned.initTransactions();
            abandoned.beginTransaction();
            abandoned
                    .send(
                            new ProducerRecord<>(
                                    topic, abandonedValue.getBytes(StandardCharsets.UTF_8)))
                    .get();
            producer.send(
                            new ProducerRecord<>(
                                    topic, visibleValue.getBytes(StandardCharsets.UTF_8)))
                    .get();
            Assertions.assertFalse(getKafkaConsumerListData(topic, 0L).contains(visibleValue));
            SinkWriter<SeaTunnelRow, KafkaCommitInfo, KafkaSinkState> retry =
                    sink.createWriter(retryContext);
            try {
                Assertions.assertEquals(
                        abandonedId, retry.prepareCommit().orElseThrow().getTransactionId());
                Awaitility.await()
                        .atMost(Duration.ofSeconds(30))
                        .untilAsserted(
                                () -> {
                                    List<String> visible = getKafkaConsumerListData(topic, 0L);
                                    Assertions.assertTrue(visible.contains(visibleValue));
                                    Assertions.assertFalse(visible.contains(abandonedValue));
                                });
            } finally {
                retry.close();
            }
        }
    }

    @Test
    public void shouldFenceAbandonedBrokerTransactionDuringRestore() throws Exception {
        String suffix = Long.toUnsignedString(System.nanoTime());
        String topic = "restore_fences_abandoned_transaction_" + suffix;
        String transactionPrefix = "restore-fencing-" + suffix;
        String abandonedValue = "abandoned-" + suffix;
        String visibleValue = "visible-after-abort-" + suffix;
        createKafkaTopic(topic);

        KafkaSink sink = createExactlyOnceSink(topic, transactionPrefix);
        DefaultSinkWriterContext context = new DefaultSinkWriterContext("restore-fencing", 0, 1);
        List<KafkaSinkState> state;
        SinkWriter<SeaTunnelRow, KafkaCommitInfo, KafkaSinkState> original =
                sink.createWriter(context);
        try {
            state = original.snapshotState(1L);
        } finally {
            original.close();
        }

        String savedTransactionId = state.get(0).getTransactionId();
        String savedWriterPrefix =
                savedTransactionId.substring(0, savedTransactionId.lastIndexOf('-'));
        String abandonedTransactionId = savedWriterPrefix + "-2";
        Properties transactionalProperties =
                transactionalProducerProperties(abandonedTransactionId);
        try (KafkaProducer<byte[], byte[]> abandonedProducer =
                new KafkaProducer<>(transactionalProperties)) {
            abandonedProducer.initTransactions();
            abandonedProducer.beginTransaction();
            abandonedProducer
                    .send(
                            new ProducerRecord<>(
                                    topic, null, abandonedValue.getBytes(StandardCharsets.UTF_8)))
                    .get();
            abandonedProducer.flush();

            producer.send(
                            new ProducerRecord<>(
                                    topic, null, visibleValue.getBytes(StandardCharsets.UTF_8)))
                    .get();
            Assertions.assertFalse(
                    getKafkaConsumerListData(topic, 0L).contains(visibleValue),
                    "The open transaction must hold back later read_committed data before restore");

            SinkWriter<SeaTunnelRow, KafkaCommitInfo, KafkaSinkState> restored =
                    sink.restoreWriter(context, state);
            try {
                Awaitility.await()
                        .atMost(Duration.ofSeconds(30))
                        .untilAsserted(
                                () -> {
                                    List<String> visible = getKafkaConsumerListData(topic, 0L);
                                    Assertions.assertTrue(
                                            visible.contains(visibleValue),
                                            "Restore cleanup must advance the last stable offset");
                                    Assertions.assertFalse(
                                            visible.contains(abandonedValue),
                                            "The abandoned transactional record must remain invisible");
                                });
            } finally {
                restored.close();
            }
        }
    }

    @TestTemplate
    public void testKafkaToKafkaExactlyOnceOnBatch(TestContainer container)
            throws InterruptedException, IOException {
        String producerTopic = "kafka_topic_exactly_batch_once_1";
        String consumerTopic = "kafka_topic_exactly_batch_once_2";
        String sourceData = "Seatunnel Exactly Once Example";
        long sinkStartOffset = endOffsetOnP0(consumerTopic);
        Properties transactionalProperties = new Properties();
        transactionalProperties.put(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
        transactionalProperties.put(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        transactionalProperties.put(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        transactionalProperties.put(
                ProducerConfig.TRANSACTIONAL_ID_CONFIG,
                "batch-completion-" + container.identifier().name());
        // Commit/abort markers advance offsets without becoming visible READ_COMMITTED rows.
        try (KafkaProducer<byte[], byte[]> transactionalProducer =
                new KafkaProducer<>(transactionalProperties)) {
            transactionalProducer.initTransactions();
            transactionalProducer.beginTransaction();
            for (int i = 0; i < 10; i++) {
                transactionalProducer.send(
                        new ProducerRecord<>(
                                producerTopic, null, sourceData.getBytes(StandardCharsets.UTF_8)));
            }
            transactionalProducer.commitTransaction();
            transactionalProducer.beginTransaction();
            transactionalProducer.send(
                    new ProducerRecord<>(
                            producerTopic, null, "aborted-row".getBytes(StandardCharsets.UTF_8)));
            transactionalProducer.flush();
            transactionalProducer.abortTransaction();
        }
        long expectedVisibleRows = getKafkaConsumerListData(producerTopic, 0L).size();
        Assertions.assertTrue(expectedVisibleRows >= 10, "Committed source rows must be visible");
        Container.ExecResult execResult =
                container.executeJob("/kafka/kafka_to_kafka_exactly_once_batch.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        Assertions.assertTrue(
                checkData(consumerTopic, sinkStartOffset, expectedVisibleRows, sourceData));
    }

    // Compare the values of data fields obtained from consumers
    private boolean checkData(String topicName, long startOffset, long expectedCount, String data) {
        return checkData(topicName, startOffset, expectedCount, data, Collections.emptyList());
    }

    /**
     * Sends one text record and waits for the broker acknowledgement so producer-side delivery
     * issues surface immediately instead of appearing later as assertion flakes.
     */
    private void sendTextRecordAndWait(String topicName, String data) {
        sendTextRecordAndWait(topicName, null, data);
    }

    private void sendTextRecordAndWait(String topicName, Integer partition, String data) {
        ProducerRecord<byte[], byte[]> record =
                new ProducerRecord<>(
                        topicName, partition, null, data.getBytes(StandardCharsets.UTF_8));
        try {
            producer.send(record).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while sending Kafka test record", e);
        } catch (ExecutionException e) {
            throw new RuntimeException("Failed to send Kafka test record to topic " + topicName, e);
        }
    }

    private KafkaSink createExactlyOnceSink(String topic, String transactionPrefix) {
        Map<String, Object> config = new HashMap<>();
        config.put("bootstrap.servers", kafkaContainer.getBootstrapServers());
        config.put("topic", topic);
        config.put("format", "text");
        config.put("semantics", "EXACTLY_ONCE");
        config.put("transaction_prefix", transactionPrefix);
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"value"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
        CatalogTable table =
                CatalogTableUtil.getCatalogTable("test", "test", "test", "test", rowType);
        return new KafkaSink(ReadonlyConfig.fromMap(config), table);
    }

    private Properties transactionalProducerProperties(String transactionId) {
        Properties properties = new Properties();
        properties.put(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        properties.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionId);
        return properties;
    }

    private boolean checkData(
            String topicName,
            long startOffset,
            long expectedCount,
            String data,
            List<String> ignoredValues) {
        List<String> listData = getKafkaConsumerListData(topicName, startOffset);
        List<String> matchedData = new ArrayList<>();
        for (String value : listData) {
            if (data.equals(value)) {
                matchedData.add(value);
                continue;
            }
            if (ignoredValues.contains(value)) {
                continue;
            }
            log.error(
                    "testKafkaToKafkaExactlyOnce get unexpected data value {}, start offset {}",
                    value,
                    startOffset);
            return false;
        }
        if (matchedData.isEmpty() || matchedData.size() != expectedCount) {
            log.error(
                    "testKafkaToKafkaExactlyOnce get data size is not expect,get matched data size {},visible data size {},start offset {},expected count {}",
                    matchedData.size(),
                    listData.size(),
                    startOffset,
                    expectedCount);
            return false;
        }
        return true;
    }

    private @NotNull DefaultSeaTunnelRowSerializer getDefaultSeaTunnelRowSerializer(
            String topic, SeaTunnelRowType seaTunnelRowType, ReadonlyConfig readonlyConfig) {
        // Create serializer
        DefaultSeaTunnelRowSerializer serializer =
                DefaultSeaTunnelRowSerializer.create(
                        topic,
                        seaTunnelRowType,
                        MessageFormat.PROTOBUF,
                        DEFAULT_FIELD_DELIMITER,
                        readonlyConfig);
        return serializer;
    }

    private void sendData(DefaultSeaTunnelRowSerializer serializer) {
        // Produce records to Kafka
        IntStream.range(0, 20)
                .forEach(
                        i -> {
                            try {
                                SeaTunnelRow originalRow = buildSeaTunnelRow();
                                ProducerRecord<byte[], byte[]> producerRecord =
                                        serializer.serializeRow(originalRow);
                                producer.send(producerRecord).get();
                            } catch (InterruptedException | ExecutionException e) {
                                throw new RuntimeException("Error sending Kafka message", e);
                            }
                        });

        producer.flush();
    }

    private byte[] wrapWithSchemaRegistryHeader(byte[] protobufBytes) {
        // Confluent Schema Registry Protobuf wire format:
        // magic byte (0) + 4 bytes schema id + 1 byte message index (varint for value 1)
        byte magic = 0;
        int schemaId = 1;
        byte[] header = new byte[6];
        header[0] = magic;
        header[1] = (byte) ((schemaId >> 24) & 0xFF);
        header[2] = (byte) ((schemaId >> 16) & 0xFF);
        header[3] = (byte) ((schemaId >> 8) & 0xFF);
        header[4] = (byte) (schemaId & 0xFF);
        header[5] = 1; // single message index

        byte[] result = new byte[header.length + protobufBytes.length];
        System.arraycopy(header, 0, result, 0, header.length);
        System.arraycopy(protobufBytes, 0, result, header.length, protobufBytes.length);
        return result;
    }

    private void sendSchemaRegistryHeaderData(DefaultSeaTunnelRowSerializer serializer) {
        // Produce Schema Registry wire-format records to Kafka
        IntStream.range(0, 20)
                .forEach(
                        i -> {
                            try {
                                SeaTunnelRow originalRow = buildSeaTunnelRow();
                                ProducerRecord<byte[], byte[]> originalRecord =
                                        serializer.serializeRow(originalRow);
                                byte[] wrappedValue =
                                        wrapWithSchemaRegistryHeader(originalRecord.value());
                                ProducerRecord<byte[], byte[]> wrappedRecord =
                                        new ProducerRecord<>(
                                                originalRecord.topic(),
                                                originalRecord.partition(),
                                                originalRecord.key(),
                                                wrappedValue);
                                producer.send(wrappedRecord).get();
                            } catch (InterruptedException | ExecutionException e) {
                                throw new RuntimeException(
                                        "Error sending Kafka message with Schema Registry header",
                                        e);
                            }
                        });

        producer.flush();
    }

    @TestTemplate
    public void testKafkaProtobufForTransformToAssert(TestContainer container)
            throws IOException, InterruptedException, URISyntaxException {

        String confFile = "/protobuf/kafka_protobuf_transform_to_assert.conf";
        String path = getTestConfigFile(confFile);
        Config config = ConfigFactory.parseFile(new File(path));
        Config sinkConfig = config.getConfigList("source").get(0);
        ReadonlyConfig readonlyConfig = ReadonlyConfig.fromConfig(sinkConfig);
        SeaTunnelRowType seaTunnelRowType = buildSeaTunnelRowType();

        // Create serializer
        DefaultSeaTunnelRowSerializer serializer =
                getDefaultSeaTunnelRowSerializer(
                        "test_protobuf_topic_transform_fake_source",
                        seaTunnelRowType,
                        readonlyConfig);

        // Produce records to Kafka
        sendData(serializer);

        // Execute the job and validate
        Container.ExecResult execResult = container.executeJob(confFile);
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        try (KafkaConsumer<byte[], byte[]> consumer =
                new KafkaConsumer<>(kafkaByteConsumerConfig())) {
            consumer.subscribe(Arrays.asList("verify_protobuf_transform"));
            Map<TopicPartition, Long> offsets =
                    consumer.endOffsets(
                            Arrays.asList(new TopicPartition("verify_protobuf_transform", 0)));
            Long endOffset = offsets.entrySet().iterator().next().getValue();
            Long lastProcessedOffset = -1L;

            do {
                ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<byte[], byte[]> record : records) {
                    if (lastProcessedOffset < record.offset()) {
                        String data = new String(record.value(), "UTF-8");
                        ObjectNode jsonNodes = JsonUtils.parseObject(data);
                        Assertions.assertEquals(jsonNodes.size(), 2);
                        Assertions.assertEquals(jsonNodes.get("city").asText(), "city_value");
                        Assertions.assertEquals(jsonNodes.get("c_string").asText(), "test data");
                    }
                    lastProcessedOffset = record.offset();
                }
            } while (lastProcessedOffset < endOffset - 1);
        }
    }

    @TestTemplate
    public void testKafkaProtobufSchemaRegistryHeaderForTransformToAssert(TestContainer container)
            throws IOException, InterruptedException, URISyntaxException {

        String confFile =
                "/protobuf/kafka_protobuf_schema_registry_header_transform_to_assert.conf";
        String path = getTestConfigFile(confFile);
        Config config = ConfigFactory.parseFile(new File(path));
        Config sinkConfig = config.getConfigList("source").get(0);
        ReadonlyConfig readonlyConfig = ReadonlyConfig.fromConfig(sinkConfig);
        SeaTunnelRowType seaTunnelRowType = buildSeaTunnelRowType();

        // Create serializer
        DefaultSeaTunnelRowSerializer serializer =
                getDefaultSeaTunnelRowSerializer(
                        "test_protobuf_schema_registry_topic_transform_fake_source",
                        seaTunnelRowType,
                        readonlyConfig);

        // Produce Schema Registry wire-format records to Kafka
        sendSchemaRegistryHeaderData(serializer);

        // Execute the job and validate
        Container.ExecResult execResult = container.executeJob(confFile);
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        try (KafkaConsumer<byte[], byte[]> consumer =
                new KafkaConsumer<>(kafkaByteConsumerConfig())) {
            consumer.subscribe(Arrays.asList("verify_protobuf_schema_registry_transform"));
            Map<TopicPartition, Long> offsets =
                    consumer.endOffsets(
                            Arrays.asList(
                                    new TopicPartition(
                                            "verify_protobuf_schema_registry_transform", 0)));
            Long endOffset = offsets.entrySet().iterator().next().getValue();
            Long lastProcessedOffset = -1L;

            do {
                ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<byte[], byte[]> record : records) {
                    if (lastProcessedOffset < record.offset()) {
                        String data = new String(record.value(), "UTF-8");
                        ObjectNode jsonNodes = JsonUtils.parseObject(data);
                        Assertions.assertEquals(jsonNodes.size(), 2);
                        Assertions.assertEquals(jsonNodes.get("city").asText(), "city_value");
                        Assertions.assertEquals(jsonNodes.get("c_string").asText(), "test data");
                    }
                    lastProcessedOffset = record.offset();
                }
            } while (lastProcessedOffset < endOffset - 1);
        }
    }

    public static String getTestConfigFile(String configFile)
            throws FileNotFoundException, URISyntaxException {
        URL resource = KafkaIT.class.getResource(configFile);
        if (resource == null) {
            throw new FileNotFoundException("Can't find config file: " + configFile);
        }
        return Paths.get(resource.toURI()).toString();
    }

    public void testKafkaLatestToConsole(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/kafka/kafkasource_latest_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    public void testKafkaEarliestToConsole(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/kafka/kafkasource_earliest_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    public void testKafkaSpecificOffsetsToConsole(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/kafka/kafkasource_specific_offsets_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    public void testKafkaGroupOffsetsToConsole(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/kafka/kafkasource_group_offset_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    public void testKafkaGroupOffsetsToConsoleWithCommitOffset(TestContainer container)
            throws IOException, InterruptedException, ExecutionException {
        Container.ExecResult execResult =
                container.executeJob(
                        "/kafka/kafkasource_group_offset_to_console_with_commit_offset.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        String consumerGroup = "SeaTunnel-Consumer-Group";
        TopicPartition topicPartition =
                new TopicPartition("test_topic_group_with_commit_offset", 0);
        try (AdminClient adminClient = createKafkaAdmin()) {
            ListConsumerGroupOffsetsOptions options =
                    new ListConsumerGroupOffsetsOptions()
                            .topicPartitions(Arrays.asList(topicPartition));
            Map<TopicPartition, Long> topicOffset =
                    adminClient
                            .listConsumerGroupOffsets(consumerGroup, options)
                            .partitionsToOffsetAndMetadata()
                            .thenApply(
                                    result -> {
                                        Map<TopicPartition, Long> offsets = new HashMap<>();
                                        result.forEach(
                                                (tp, oam) -> {
                                                    if (oam != null) {
                                                        offsets.put(tp, oam.offset());
                                                    }
                                                });
                                        return offsets;
                                    })
                            .get();
            Assertions.assertEquals(100L, topicOffset.get(topicPartition));
        }
    }

    public void testKafkaTimestampToConsole(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/kafka/kafkasource_timestamp_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    public void testKafkaWithEndTimestampToConsole(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/kafka/kafkasource_endTimestamp_to_console.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @Override
    protected String kafkaBootstrapServers() {
        return kafkaContainer.getBootstrapServers();
    }

    private AdminClient createKafkaAdmin() {
        Properties props = new Properties();
        String bootstrapServers = kafkaContainer.getBootstrapServers();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        return AdminClient.create(props);
    }

    /**
     * Create a dedicated Kafka topic for streaming tests that require isolated records and offsets.
     *
     * <p>Each registered topic is removed during class cleanup.
     */
    private void createKafkaTopic(String topicName) {
        createKafkaTopic(topicName, 1);
    }

    private void createKafkaTopic(String topicName, int partitions) {
        NewTopic topic = new NewTopic(topicName, partitions, (short) 1);
        topic.configs(Collections.singletonMap("retention.ms", "-1"));
        try (AdminClient adminClient = createKafkaAdmin()) {
            adminClient.createTopics(Collections.singletonList(topic)).all().get();
            if (!dynamicTopics.contains(topicName)) {
                dynamicTopics.add(topicName);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Interrupted while creating Kafka topic " + topicName, e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Failed to create Kafka topic " + topicName, e);
        }
    }

    /**
     * Recreate a fixed topic so restore tests can start from a clean partition state without
     * inheriting offsets or retained records from earlier runs.
     */
    private void recreateKafkaTopic(String topicName) {
        try (AdminClient adminClient = createKafkaAdmin()) {
            adminClient.deleteTopics(Collections.singletonList(topicName)).all().get();
            Awaitility.await()
                    .atMost(Duration.ofSeconds(30))
                    .untilAsserted(
                            () ->
                                    Assertions.assertFalse(
                                            adminClient
                                                    .listTopics()
                                                    .names()
                                                    .get()
                                                    .contains(topicName)));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Interrupted while recreating Kafka topic " + topicName, e);
        } catch (ExecutionException e) {
            log.info(
                    "Kafka topic {} did not exist before recreation or could not be deleted cleanly: {}",
                    topicName,
                    e.getMessage());
        }
        createKafkaTopic(topicName);
    }

    /**
     * Builds the dynamic {@code -i key=value} variables for the exactly-once streaming template.
     *
     * <p>Each test run uses isolated topics and a dedicated consumer group.
     */
    private List<String> buildExactlyOnceStreamingVariables(
            String sourceTopic, String sinkTopic, String consumerGroup) {
        return Arrays.asList(
                EXACTLY_ONCE_SOURCE_TOPIC_VARIABLE + "=" + sourceTopic,
                EXACTLY_ONCE_SINK_TOPIC_VARIABLE + "=" + sinkTopic,
                EXACTLY_ONCE_CONSUMER_GROUP_VARIABLE + "=" + consumerGroup);
    }

    /**
     * Build the dynamic {@code -i key=value} variables for Kafka restore-mode templates.
     *
     * <p>Each test invocation uses isolated Kafka topics and a consumer group.
     */
    private List<String> buildKafkaRestoreVariables(
            String sourceTopic, String sinkTopic, String consumerGroup) {
        return Arrays.asList(
                "sourceTopic=" + sourceTopic,
                "sinkTopic=" + sinkTopic,
                "consumerGroup=" + consumerGroup);
    }

    private void initKafkaProducer() {
        Properties props = new Properties();
        String bootstrapServers = kafkaContainer.getBootstrapServers();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        producer = new KafkaProducer<>(props);
    }

    private Properties kafkaConsumerConfig() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "seatunnel-kafka-sink-group");
        props.put(
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                OffsetResetStrategy.EARLIEST.toString().toLowerCase());
        // exactly once semantics must set config read_commit
        props.put(
                ConsumerConfig.ISOLATION_LEVEL_CONFIG,
                IsolationLevel.READ_COMMITTED.name().toLowerCase());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return props;
    }

    private Properties kafkaByteConsumerConfig() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "seatunnel-kafka-sink-group");
        props.put(
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                OffsetResetStrategy.EARLIEST.toString().toLowerCase());
        props.setProperty(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class.getName());
        props.setProperty(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class.getName());
        return props;
    }

    private void generateTestData(ProducerRecordConverter converter, int start, int end) {
        try {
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
                                    LocalDate.of(2024, 1, 1),
                                    LocalDateTime.of(2024, 1, 1, 12, 59, 23)
                                });
                ProducerRecord<byte[], byte[]> producerRecord = converter.convert(row);
                producer.send(producerRecord).get();
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        producer.flush();
    }

    private void generateWithTimestampTestData(
            ProducerRecordConverter converter,
            int start,
            int end,
            long startTimestamp,
            int partition) {
        try {
            for (int i = start; i < end; i++) {
                SeaTunnelRow row =
                        new SeaTunnelRow(
                                new Object[] {
                                    Long.valueOf(i), startTimestamp + i * 1000, partition
                                });
                ProducerRecord<byte[], byte[]> producerRecord = converter.convert(row);
                producer.send(producerRecord).get();
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        producer.flush();
    }

    private void generateNativeTestData(String topic, int start, int end) {
        try {
            for (int i = start; i < end; i++) {
                Integer partition = 0;
                Long timestamp = System.currentTimeMillis();
                byte[] key = ("native-key" + i).getBytes(StandardCharsets.UTF_8);
                byte[] value = ("native-value" + i).getBytes(StandardCharsets.UTF_8);

                Header header1 =
                        new RecordHeader("header1", "value1".getBytes(StandardCharsets.UTF_8));
                Header header2 =
                        new RecordHeader("header2", "value2".getBytes(StandardCharsets.UTF_8));
                List<Header> headers = Arrays.asList(header1, header2);
                ProducerRecord<byte[], byte[]> record =
                        new ProducerRecord<>(topic, partition, timestamp, key, value, headers);
                producer.send(record).get();
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        producer.flush();
    }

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

    private Map<String, String> getKafkaConsumerData(String topicName) {
        Map<String, String> data = new HashMap<>();
        KafkaConsumer<String, String> consumer = null;
        try {
            consumer = new KafkaConsumer<>(kafkaConsumerConfig());
            consumer.subscribe(Arrays.asList(topicName));
            Map<TopicPartition, Long> offsets =
                    consumer.endOffsets(Arrays.asList(new TopicPartition(topicName, 0)));
            Long endOffset = offsets.entrySet().iterator().next().getValue();
            Long lastProcessedOffset = -1L;

            do {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    if (lastProcessedOffset < record.offset()) {
                        data.put(record.key(), record.value());
                    }
                    lastProcessedOffset = record.offset();
                }
            } while (lastProcessedOffset < endOffset - 1);
            return data;
        } finally {
            closeKafkaConsumer(consumer);
        }
    }

    private List<ConsumerRecord<String, String>> getKafkaRecordData(String topicName) {
        KafkaConsumer<String, String> consumer = null;
        try {
            List<ConsumerRecord<String, String>> data = new ArrayList<>();
            consumer = new KafkaConsumer<>(kafkaConsumerConfig());
            consumer.subscribe(Arrays.asList(topicName));
            Map<TopicPartition, Long> offsets =
                    consumer.endOffsets(Arrays.asList(new TopicPartition(topicName, 0)));
            Long endOffset = offsets.entrySet().iterator().next().getValue();
            Long lastProcessedOffset = -1L;

            do {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    if (lastProcessedOffset < record.offset()) {
                        data.add(record);
                    }
                    lastProcessedOffset = record.offset();
                }
            } while (lastProcessedOffset < endOffset - 1);
            return data;
        } finally {
            closeKafkaConsumer(consumer);
        }
    }

    private List<String> getKafkaConsumerListData(String topicName) {
        List<String> data = new ArrayList<>();
        KafkaConsumer<String, String> consumer = null;
        try {
            consumer = new KafkaConsumer<>(kafkaConsumerConfig());
            consumer.subscribe(Arrays.asList(topicName));
            Map<TopicPartition, Long> offsets =
                    consumer.endOffsets(Arrays.asList(new TopicPartition(topicName, 0)));
            Long endOffset = offsets.entrySet().iterator().next().getValue();
            Long lastProcessedOffset = -1L;

            do {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    if (lastProcessedOffset < record.offset()) {
                        data.add(record.value());
                    }
                    lastProcessedOffset = record.offset();
                }
            } while (lastProcessedOffset < endOffset - 1);
            return data;
        } finally {
            closeKafkaConsumer(consumer);
        }
    }

    private List<String> getKafkaConsumerListData(String topicName, long startOffset) {
        KafkaConsumer<String, String> consumer = null;
        try {
            List<String> data = new ArrayList<>();
            consumer = new KafkaConsumer<>(kafkaManualConsumerConfig());
            TopicPartition topicPartition = new TopicPartition(topicName, 0);
            consumer.assign(Collections.singletonList(topicPartition));
            consumer.seek(topicPartition, startOffset);
            // READ_COMMITTED consumers may skip aborted transactional offsets, so N committed
            // records are not guaranteed to occupy N contiguous offsets after startOffset.
            long visibleEndOffsetExclusive =
                    consumer.endOffsets(Collections.singletonList(topicPartition))
                            .get(topicPartition);
            long nextOffset = startOffset;
            int consecutiveEmptyPolls = 0;
            Set<Long> seenOffsets = new HashSet<>();
            do {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                if (records.isEmpty()) {
                    consecutiveEmptyPolls++;
                } else {
                    consecutiveEmptyPolls = 0;
                    for (ConsumerRecord<String, String> record : records.records(topicPartition)) {
                        if (record.offset() >= startOffset && seenOffsets.add(record.offset())) {
                            data.add(record.value());
                        }
                    }
                }
                long currentPosition = consumer.position(topicPartition);
                // Exactly-once topics can contain transaction control records or aborted records
                // that advance offsets without surfacing visible READ_COMMITTED records. Track the
                // consumer position so we do not stop early while the broker is still advancing the
                // transactional scan range.
                if (records.isEmpty()
                        && shouldStopAfterEmptyReadCommittedPoll(
                                currentPosition, nextOffset, consecutiveEmptyPolls)) {
                    break;
                }
                nextOffset = currentPosition;
            } while (nextOffset < visibleEndOffsetExclusive && consecutiveEmptyPolls < 20);
            return data;
        } finally {
            closeKafkaConsumer(consumer);
        }
    }

    /**
     * Decides whether repeated empty READ_COMMITTED polls are stable enough to stop scanning.
     *
     * <p>If the broker advances the consumer position across aborted or control records, the scan
     * must continue even when no visible records are returned.
     */
    static boolean shouldStopAfterEmptyReadCommittedPoll(
            long currentPosition, long previousPosition, int consecutiveEmptyPolls) {
        return currentPosition == previousPosition && consecutiveEmptyPolls >= 20;
    }

    private Properties kafkaManualConsumerConfig() {
        Properties props = kafkaConsumerConfig();
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        return props;
    }

    private void closeKafkaConsumer(KafkaConsumer<String, String> consumer) {
        if (consumer != null) {
            try {
                consumer.close();
            } catch (Exception e) {
                log.warn("Close kafka consumer failed.");
            }
        }
    }

    private List<SeaTunnelRow> getKafkaSTRow(String topicName, ConsumerRecordConverter converter) {
        List<SeaTunnelRow> data = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer =
                new KafkaConsumer<>(kafkaByteConsumerConfig())) {
            consumer.subscribe(Arrays.asList(topicName));
            Map<TopicPartition, Long> offsets =
                    consumer.endOffsets(Arrays.asList(new TopicPartition(topicName, 0)));
            Long endOffset = offsets.entrySet().iterator().next().getValue();
            Long lastProcessedOffset = -1L;

            do {
                ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<byte[], byte[]> record : records) {
                    if (lastProcessedOffset < record.offset()) {
                        data.add(converter.convert(record.value()));
                    }
                    lastProcessedOffset = record.offset();
                }
            } while (lastProcessedOffset < endOffset - 1);
        }
        return data;
    }

    interface ProducerRecordConverter {
        ProducerRecord<byte[], byte[]> convert(SeaTunnelRow row);
    }

    interface ConsumerRecordConverter {
        SeaTunnelRow convert(byte[] value);
    }

    private SeaTunnelRow buildSeaTunnelRow() {
        SeaTunnelRow seaTunnelRow = new SeaTunnelRow(10);

        Map<String, Float> attributesMap = new HashMap<>();
        attributesMap.put("k1", 0.1F);
        attributesMap.put("k2", 2.3F);

        String[] phoneNumbers = {"1", "2"};
        byte[] byteVal = {1, 2, 3};

        SeaTunnelRow address = new SeaTunnelRow(3);
        address.setField(0, "city_value");
        address.setField(1, "state_value");
        address.setField(2, "street_value");

        seaTunnelRow.setField(0, 123);
        seaTunnelRow.setField(1, 123123123123L);
        seaTunnelRow.setField(2, 0.123f);
        seaTunnelRow.setField(3, 0.123d);
        seaTunnelRow.setField(4, false);
        seaTunnelRow.setField(5, "test data");
        seaTunnelRow.setField(6, byteVal);
        seaTunnelRow.setField(7, address);
        seaTunnelRow.setField(8, attributesMap);
        seaTunnelRow.setField(9, phoneNumbers);

        return seaTunnelRow;
    }

    private SeaTunnelRowType buildSeaTunnelRowType() {
        SeaTunnelRowType addressType =
                new SeaTunnelRowType(
                        new String[] {"city", "state", "street"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.STRING_TYPE, BasicType.STRING_TYPE, BasicType.STRING_TYPE
                        });

        return new SeaTunnelRowType(
                new String[] {
                    "c_int32",
                    "c_int64",
                    "c_float",
                    "c_double",
                    "c_bool",
                    "c_string",
                    "c_bytes",
                    "Address",
                    "attributes",
                    "phone_numbers"
                },
                new SeaTunnelDataType<?>[] {
                    BasicType.INT_TYPE,
                    BasicType.LONG_TYPE,
                    BasicType.FLOAT_TYPE,
                    BasicType.DOUBLE_TYPE,
                    BasicType.BOOLEAN_TYPE,
                    BasicType.STRING_TYPE,
                    PrimitiveByteArrayType.INSTANCE,
                    addressType,
                    new MapType<>(BasicType.STRING_TYPE, BasicType.FLOAT_TYPE),
                    ArrayType.STRING_ARRAY_TYPE
                });
    }
}
