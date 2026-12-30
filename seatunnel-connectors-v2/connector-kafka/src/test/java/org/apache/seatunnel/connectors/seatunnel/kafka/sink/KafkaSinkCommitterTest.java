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

package org.apache.seatunnel.connectors.seatunnel.kafka.sink;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableSink;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSemantics;
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaAggregatedCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaCommitInfo;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

class KafkaSinkCommitterTest {

    /**
     * A transaction that cannot be committed fails with the transaction id instead of an unchecked
     * client exception, the same way through {@code commit}, which Flink 1.13 to 1.18 calls for
     * restored and new transactions, and {@code restoreCommit}, which Zeta calls on a restore. The
     * real broker outcomes (already committed, aborted, timed out, expired) are covered by the
     * Kafka E2E test.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCommitNamesTheTransactionItCannotCommit(boolean restore) {
        KafkaSinkCommitter committer =
                new KafkaSinkCommitter(ReadonlyConfig.fromMap(new HashMap<>()));
        // No bootstrap servers or serializers: the producer cannot even be created.
        KafkaCommitInfo commitInfo =
                new KafkaCommitInfo("seatunnel-7-1", new Properties(), 3L, (short) 0, true);
        List<KafkaAggregatedCommitInfo> checkpoint =
                Collections.singletonList(
                        new KafkaAggregatedCommitInfo(Collections.singletonList(commitInfo)));

        IOException exception =
                Assertions.assertThrows(
                        IOException.class,
                        () -> {
                            if (restore) {
                                committer.restoreCommit(checkpoint);
                            } else {
                                committer.commit(checkpoint);
                            }
                        });

        Assertions.assertTrue(exception.getMessage().contains("seatunnel-7-1"));
        Assertions.assertTrue(exception.getCause() instanceof RuntimeException);
    }

    /**
     * The sink commits through the aggregated committer, whose commit info Zeta stores with each
     * checkpoint, and no longer through a plain committer.
     */
    @Test
    void testSinkCommitsThroughTheAggregatedCommitter() throws IOException {
        KafkaSink sink = sink(KafkaSemantics.EXACTLY_ONCE);
        Assertions.assertFalse(sink.createCommitter().isPresent());
        Assertions.assertTrue(sink.createAggregatedCommitter().get() instanceof KafkaSinkCommitter);
        Assertions.assertTrue(sink.getCommitInfoSerializer().isPresent());
        Assertions.assertTrue(sink.getAggregatedCommitInfoSerializer().isPresent());
    }

    /** Every writer's transaction of a checkpoint ends up in the stored commit info. */
    @Test
    void testCombineKeepsTheTransactionOfEveryWriter() {
        KafkaSinkCommitter committer =
                new KafkaSinkCommitter(ReadonlyConfig.fromMap(new HashMap<>()));
        KafkaCommitInfo first =
                new KafkaCommitInfo("seatunnel-7-1", new Properties(), 3L, (short) 0, true);
        KafkaCommitInfo second =
                new KafkaCommitInfo("seatunnel-8-1", new Properties(), 4L, (short) 0, true);

        KafkaAggregatedCommitInfo combined = committer.combine(Arrays.asList(first, second));

        Assertions.assertEquals(Arrays.asList(first, second), combined.getCommitInfos());
    }

    /**
     * Nothing to commit or abort must not reach a broker. {@code SinkAggregatedCommitterTask}
     * aborts with null for a checkpoint without commit info.
     */
    @Test
    void testNothingToCommitOrAbortDoesNothing() throws IOException {
        KafkaSinkCommitter committer =
                new KafkaSinkCommitter(ReadonlyConfig.fromMap(new HashMap<>()));
        Assertions.assertTrue(committer.commit(Collections.emptyList()).isEmpty());
        Assertions.assertTrue(
                committer
                        .commit(
                                Collections.singletonList(
                                        new KafkaAggregatedCommitInfo(Collections.emptyList())))
                        .isEmpty());
        committer.abort(null);
        committer.abort(Collections.emptyList());
        committer.close();
    }

    /**
     * Zeta stores the sink in the job plan. The 3.1.0 release jars serialized these fixtures: an
     * AT_LEAST_ONCE KafkaSink, and a MultiTableSink over two EXACTLY_ONCE KafkaSinks. A plan stored
     * by 3.1.0 must still load, and then commits through the aggregated committer.
     */
    @Test
    void testSinksStoredBy310StillLoad() throws Exception {
        KafkaSink sink = (KafkaSink) readFixture("/serialization/kafka-sink-3.1.0.base64");
        Assertions.assertTrue(sink.createAggregatedCommitter().get() instanceof KafkaSinkCommitter);

        MultiTableSink multiTableSink =
                (MultiTableSink) readFixture("/serialization/kafka-multi-table-sink-3.1.0.base64");
        Assertions.assertEquals(2, multiTableSink.getSinks().size());
        Assertions.assertFalse(multiTableSink.createCommitter().isPresent());
        Assertions.assertTrue(multiTableSink.createAggregatedCommitter().isPresent());
    }

    /** Zeta deploys the committer inside a serialized task, before it opens any producer. */
    @Test
    void testCommitterCanBeSerialized() throws Exception {
        KafkaSinkCommitter committer =
                new KafkaSinkCommitter(ReadonlyConfig.fromMap(new HashMap<>()));
        try (ObjectOutputStream output = new ObjectOutputStream(new ByteArrayOutputStream())) {
            output.writeObject(committer);
        }
    }

    private static Object readFixture(String resource) throws Exception {
        try (InputStream input = KafkaSinkCommitterTest.class.getResourceAsStream(resource)) {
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

    private static KafkaSink sink(KafkaSemantics semantics) {
        Map<String, Object> options = new HashMap<>();
        options.put("topic", "test_topic");
        if (semantics != null) {
            options.put("semantics", semantics.name());
        }
        CatalogTable table =
                CatalogTable.of(
                        TableIdentifier.of("test", "db", "t"),
                        TableSchema.builder()
                                .column(
                                        PhysicalColumn.of(
                                                "id", BasicType.INT_TYPE, 0, true, null, null))
                                .build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "");
        return new KafkaSink(ReadonlyConfig.fromMap(options), table);
    }
}
