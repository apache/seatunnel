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

package org.apache.seatunnel.e2e.connector.pulsar;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.fake.config.FakeConfig;
import org.apache.seatunnel.connectors.seatunnel.fake.source.FakeDataGenerator;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.format.json.JsonSerializationSchema;

import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.PulsarContainer;
import org.testcontainers.shaded.org.awaitility.Awaitility;

import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

@Slf4j
public class PulsarBatchIT extends TestSuiteBase implements TestResource {

    private static final String PULSAR_IMAGE_NAME = "apachepulsar/pulsar:2.3.1";
    public static final String PULSAR_HOST = "pulsar.batch.e2e";
    public static final String TOPIC = "topic-it";
    private static final String PARTITIONED_TOPIC = "topic-it-partitioned";
    private static final int PARTITIONS = 4;
    private static final int ROWS_PER_PARTITION = 25;
    private static final String PARTITIONED_SINK_TOPIC = "topic-it-partitioned-sink";
    // The hash of this name puts the first partition on reader 0 when the parallelism is 2
    private static final String NON_PARTITIONED_TOPIC = "my-topic";
    private static final String NON_PARTITIONED_SINK_TOPIC = "topic-it-non-partitioned-sink";
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private PulsarContainer pulsarContainer;
    private PulsarClient client;
    private Producer<byte[]> producer;
    private Producer<byte[]> nonPartitionedProducer;
    private final List<Producer<byte[]>> partitionProducers = new ArrayList<>();

    private static final SeaTunnelRowType SEATUNNEL_ROW_TYPE =
            new SeaTunnelRowType(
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
                    },
                    new SeaTunnelDataType[] {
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
                        new DecimalType(38, 10),
                        PrimitiveByteArrayType.INSTANCE,
                        LocalTimeType.LOCAL_DATE_TYPE,
                        LocalTimeType.LOCAL_DATE_TIME_TYPE
                    });

    @Override
    @BeforeAll
    public void startUp() throws Exception {
        pulsarContainer =
                PulsarContainerSupport.startPulsarContainer(
                        dockerClient,
                        PULSAR_IMAGE_NAME,
                        NETWORK,
                        PULSAR_HOST,
                        Duration.ofMinutes(3));
        Awaitility.given()
                .ignoreExceptions()
                .atLeast(100, TimeUnit.MILLISECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .atMost(180, TimeUnit.SECONDS)
                .untilAsserted(this::initTopic);
        producePartitionedData();
        produceNonPartitionedData();
    }

    @Override
    public void tearDown() throws Exception {
        for (Producer<byte[]> partitionProducer : partitionProducers) {
            partitionProducer.close();
        }
        nonPartitionedProducer.close();
        producer.close();
        client.close();
        pulsarContainer.close();
    }

    private void initTopic() throws PulsarClientException {
        client = PulsarClient.builder().serviceUrl(pulsarContainer.getPulsarBrokerUrl()).build();
        producer = client.newProducer(Schema.BYTES).topic(TOPIC).create();
        produceData();
    }

    /**
     * Writes rows with the ids 0 to 99 to a topic with 4 partitions, 25 rows to each one. The
     * producers stay open until tearDown: the broker deletes a topic that has no producer and no
     * subscription for 60 seconds.
     */
    private void producePartitionedData() throws Exception {
        try (PulsarAdmin admin =
                PulsarAdmin.builder().serviceHttpUrl(pulsarContainer.getHttpServiceUrl()).build()) {
            admin.topics().createPartitionedTopic(PARTITIONED_TOPIC, PARTITIONS);
        }
        for (int partition = 0; partition < PARTITIONS; partition++) {
            Producer<byte[]> partitionProducer =
                    client.newProducer(Schema.BYTES)
                            .topic(PARTITIONED_TOPIC + "-partition-" + partition)
                            .create();
            partitionProducers.add(partitionProducer);
            for (int i = 0; i < ROWS_PER_PARTITION; i++) {
                int id = partition * ROWS_PER_PARTITION + i;
                partitionProducer.send(("{\"id\":" + id + "}").getBytes(StandardCharsets.UTF_8));
            }
        }
    }

    /** Writes one row to a topic without partitions. The producer stays open until tearDown. */
    private void produceNonPartitionedData() throws Exception {
        nonPartitionedProducer =
                client.newProducer(Schema.BYTES).topic(NON_PARTITIONED_TOPIC).create();
        nonPartitionedProducer.send("{\"id\":0}".getBytes(StandardCharsets.UTF_8));
    }

    private void produceData() {

        try {
            URL resource = PulsarBatchIT.class.getResource("/fake_source.conf");
            Config config =
                    ConfigFactory.parseFile(new File(Paths.get(resource.toURI()).toString()));

            FakeConfig fakeConfig = FakeConfig.buildWithConfig(ReadonlyConfig.fromConfig(config));
            FakeDataGenerator fakeDataGenerator = new FakeDataGenerator(fakeConfig, null);
            List<SeaTunnelRow> seaTunnelRows = fakeDataGenerator.generateFakedRows(100);
            JsonSerializationSchema jsonSerializationSchema =
                    new JsonSerializationSchema(SEATUNNEL_ROW_TYPE);
            for (SeaTunnelRow seaTunnelRow : seaTunnelRows) {
                producer.send(jsonSerializationSchema.serialize(seaTunnelRow));
            }
        } catch (Exception e) {
            throw new RuntimeException("produce data error", e);
        }
    }

    @TestTemplate
    void testPulsarBatch(TestContainer container) throws IOException, InterruptedException {
        Container.ExecResult execResult = container.executeJob("/batch_pulsar_to_console.conf");
        Assertions.assertEquals(execResult.getExitCode(), 0);
    }

    /**
     * One reader reads 4 partitions at the same time. The batch job must end, and the sink topic
     * must hold each id from 0 to 99 exactly once.
     */
    @TestTemplate
    void testPulsarBatchWithPartitionedTopic(TestContainer container) throws Exception {
        assertEachIdOnce(
                container,
                "/batch_pulsar_partitioned_to_pulsar.conf",
                PARTITIONED_SINK_TOPIC,
                PARTITIONS * ROWS_PER_PARTITION);
    }

    /** With two readers, a topic without partitions must still be read by one of them. */
    @TestTemplate
    void testPulsarBatchWithNonPartitionedTopicAndTwoReaders(TestContainer container)
            throws Exception {
        assertEachIdOnce(
                container,
                "/batch_pulsar_non_partitioned_to_pulsar.conf",
                NON_PARTITIONED_SINK_TOPIC,
                1);
    }

    /** Runs the job and checks that the sink topic gets each id from 0 to rows - 1 once. */
    private void assertEachIdOnce(
            TestContainer container, String confFile, String sinkTopic, int rows) throws Exception {
        // Subscribe before the job starts, so the consumer gets only the rows of this run.
        try (Consumer<byte[]> consumer =
                client.newConsumer()
                        .topic(sinkTopic)
                        .subscriptionName("e2e-check-" + UUID.randomUUID())
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Latest)
                        .subscribe()) {
            Container.ExecResult execResult = container.executeJob(confFile);
            Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

            Map<Integer, Long> expected =
                    IntStream.range(0, rows).boxed().collect(Collectors.toMap(id -> id, id -> 1L));
            Assertions.assertEquals(expected, readIdCounts(consumer, expected.size()));
        }
    }

    /**
     * Counts how often each id arrives. After the expected number of rows, it waits 5 more seconds,
     * so a duplicate row also shows up in the counts.
     */
    private Map<Integer, Long> readIdCounts(Consumer<byte[]> consumer, int expectedRows)
            throws Exception {
        Map<Integer, Long> counts = new HashMap<>();
        int received = 0;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (System.nanoTime() - deadline < 0) {
            Message<byte[]> message = consumer.receive(5, TimeUnit.SECONDS);
            if (message == null) {
                if (received >= expectedRows) {
                    break;
                }
                continue;
            }
            received++;
            int id = OBJECT_MAPPER.readTree(message.getData()).get("id").asInt();
            counts.merge(id, 1L, Long::sum);
            consumer.acknowledge(message);
        }
        return counts;
    }
}
