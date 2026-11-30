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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.connectors.seatunnel.kafka.sink.KafkaInternalProducer;
import org.apache.seatunnel.connectors.seatunnel.kafka.sink.KafkaSinkCommitter;
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaCommitInfo;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.DockerLoggerFactory;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * What {@link KafkaSinkCommitter#restoreCommit} does against a real broker for each state the
 * transaction of a restored checkpoint can be in. Zeta calls it on automatic recovery, so the
 * outcome decides between exactly-once rows and a failed recovery: committed again (it may already
 * be) must succeed and stay visible once; aborted, timed out or expired must fail.
 */
@Slf4j
public class KafkaRestoreCommitIT extends TestSuiteBase implements TestResource {

    private static final String IMAGE = "confluentinc/cp-kafka:7.0.9";
    private static final String TOPIC = "restore-commit";

    /** Short broker-side lifetimes so the timed-out and expired cases run in seconds. */
    private static final int TRANSACTION_TIMEOUT_MS = 3000;

    private static final long ID_EXPIRATION_MS = 20000;

    private KafkaContainer kafka;
    private KafkaSinkCommitter committer;

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        kafka =
                new KafkaContainer(DockerImageName.parse(IMAGE))
                        .withEnv(
                                "KAFKA_TRANSACTION_ABORT_TIMED_OUT_TRANSACTION_CLEANUP_INTERVAL_MS",
                                "1000")
                        .withEnv(
                                "KAFKA_TRANSACTIONAL_ID_EXPIRATION_MS",
                                String.valueOf(ID_EXPIRATION_MS))
                        .withEnv(
                                "KAFKA_TRANSACTION_REMOVE_EXPIRED_TRANSACTION_CLEANUP_INTERVAL_MS",
                                "2000")
                        .withLogConsumer(
                                new Slf4jLogConsumer(DockerLoggerFactory.getLogger(IMAGE)));
        kafka.start();
        try (AdminClient admin =
                AdminClient.create(
                        Collections.singletonMap(
                                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                                kafka.getBootstrapServers()))) {
            admin.createTopics(Collections.singleton(new NewTopic(TOPIC, 1, (short) 1)))
                    .all()
                    .get(30, TimeUnit.SECONDS);
        }
        committer = new KafkaSinkCommitter(ReadonlyConfig.fromMap(new HashMap<>()));
    }

    @AfterAll
    @Override
    public void tearDown() {
        if (kafka != null) {
            kafka.stop();
        }
    }

    @Test
    public void testCommittedTransactionIsCommittedAgainAndVisibleOnce() throws Exception {
        KafkaCommitInfo info = writeOpenTransaction("restore-committed", 3, 60000);
        committer.commit(Collections.singletonList(info));
        // The commit after checkpoint completion ran; the recovery commits the same info again.
        committer.restoreCommit(Collections.singletonList(info));
        committer.restoreCommit(Collections.singletonList(info));
        Assertions.assertEquals(3, committedRows("restore-committed"));
    }

    @Test
    public void testOpenTransactionIsCommittedOnRestore() throws Exception {
        KafkaCommitInfo info = writeOpenTransaction("restore-open", 2, 60000);
        // The commit after checkpoint completion never ran (failed or lost with its worker).
        committer.restoreCommit(Collections.singletonList(info));
        Assertions.assertEquals(2, committedRows("restore-open"));
    }

    @Test
    public void testAbortedTransactionFailsTheRestore() throws Exception {
        KafkaCommitInfo info = writeOpenTransaction("restore-aborted", 2, 60000);
        committer.abort(Collections.singletonList(info));
        Assertions.assertThrows(
                IOException.class, () -> committer.restoreCommit(Collections.singletonList(info)));
        Assertions.assertEquals(0, committedRows("restore-aborted"));
    }

    @Test
    public void testTimedOutTransactionFailsTheRestore() throws Exception {
        KafkaCommitInfo info = writeOpenTransaction("restore-timed-out", 2, TRANSACTION_TIMEOUT_MS);
        // Past transaction.timeout.ms the broker aborts the transaction and fences its epoch.
        Thread.sleep(TRANSACTION_TIMEOUT_MS * 4L);
        Assertions.assertThrows(
                IOException.class, () -> committer.restoreCommit(Collections.singletonList(info)));
        Assertions.assertEquals(0, committedRows("restore-timed-out"));
    }

    @Test
    public void testExpiredTransactionalIdFailsTheRestore() throws Exception {
        KafkaCommitInfo info = writeOpenTransaction("restore-expired", 2, 60000);
        committer.commit(Collections.singletonList(info));
        // Past transactional.id.expiration.ms the broker forgets the producer id of the id.
        Thread.sleep(ID_EXPIRATION_MS + 10000);
        Assertions.assertThrows(
                IOException.class, () -> committer.restoreCommit(Collections.singletonList(info)));
        Assertions.assertEquals(2, committedRows("restore-expired"));
    }

    /**
     * Writes rows in a transaction and keeps it open, as {@code KafkaSinkWriter#prepareCommit}
     * does, and returns the commit information it would put into the checkpoint. The producer is
     * force-closed so it does not abort the transaction, like a writer whose worker stopped.
     */
    private KafkaCommitInfo writeOpenTransaction(String transactionId, int rows, int timeoutMs) {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", kafka.getBootstrapServers());
        properties.put("key.serializer", StringSerializer.class.getName());
        properties.put("value.serializer", StringSerializer.class.getName());
        properties.put("transactional.id", transactionId);
        properties.put("transaction.timeout.ms", String.valueOf(timeoutMs));
        KafkaInternalProducer<String, String> producer =
                new KafkaInternalProducer<>(properties, transactionId);
        producer.initTransactions();
        producer.beginTransaction();
        for (int i = 0; i < rows; i++) {
            producer.send(new ProducerRecord<>(TOPIC, transactionId, transactionId + "-" + i));
        }
        producer.flush();
        KafkaCommitInfo info =
                new KafkaCommitInfo(
                        transactionId,
                        properties,
                        producer.getProducerId(),
                        producer.getEpoch(),
                        producer.isTxnStarted());
        producer.close(Duration.ZERO);
        return info;
    }

    /** Rows of one transaction that a read_committed consumer sees. */
    private int committedRows(String transactionId) {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", kafka.getBootstrapServers());
        properties.put("key.deserializer", StringDeserializer.class.getName());
        properties.put("value.deserializer", StringDeserializer.class.getName());
        properties.put("isolation.level", "read_committed");
        properties.put("enable.auto.commit", "false");
        List<String> rows = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties)) {
            TopicPartition partition = new TopicPartition(TOPIC, 0);
            consumer.assign(Collections.singletonList(partition));
            consumer.seekToBeginning(Collections.singletonList(partition));
            long idleUntil = System.currentTimeMillis() + 4000;
            while (System.currentTimeMillis() < idleUntil) {
                for (ConsumerRecord<String, String> record :
                        consumer.poll(Duration.ofMillis(500))) {
                    if (transactionId.equals(record.key())) {
                        rows.add(record.value());
                    }
                    idleUntil = System.currentTimeMillis() + 4000;
                }
            }
        }
        return rows.size();
    }
}
