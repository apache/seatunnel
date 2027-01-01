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
import org.apache.seatunnel.connectors.seatunnel.kafka.sink.KafkaTransactionSender;
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaAggregatedCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaCommitInfo;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TransactionState;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TransactionalIdNotFoundException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.awaitility.Awaitility.await;

/**
 * What {@link KafkaSinkCommitter#restoreCommit} does against a real broker for each state the
 * transaction of a restored checkpoint can be in. Zeta calls it on every restore, so the outcome
 * decides between exactly-once rows and a failed restore: committed again (it may already be) must
 * succeed and stay visible once; aborted or timed out must fail; a transactional id the broker no
 * longer knows must fail too, as the broker cannot tell whether it was committed or aborted. The
 * local committer of a Flink 1.13 to 1.18 sink commits restored transactions through {@link
 * KafkaSinkCommitter#commit}, so every case runs through both methods.
 */
@Slf4j
public class KafkaRestoreCommitIT extends TestSuiteBase implements TestResource {

    private static final String IMAGE = "confluentinc/cp-kafka:7.0.9";
    private static final String TOPIC = "restore-commit";

    /** Zeta commits the transactions of a restored checkpoint through restoreCommit. */
    private static final String RESTORE_COMMIT = "restoreCommit";

    /**
     * The local committer of a Flink 1.13 to 1.18 sink commits restored transactions through
     * commit.
     */
    private static final String COMMIT = "commit";

    /** Short broker-side lifetimes so the timed-out and expired cases run in seconds. */
    private static final int TRANSACTION_TIMEOUT_MS = 3000;

    private static final long ID_EXPIRATION_MS = 20000;

    private KafkaContainer kafka;
    private AdminClient admin;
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
        admin =
                AdminClient.create(
                        Collections.singletonMap(
                                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                                kafka.getBootstrapServers()));
        admin.createTopics(Collections.singleton(new NewTopic(TOPIC, 1, (short) 1)))
                .all()
                .get(30, TimeUnit.SECONDS);
        committer = new KafkaSinkCommitter(ReadonlyConfig.fromMap(new HashMap<>()));
    }

    @AfterAll
    @Override
    public void tearDown() {
        if (admin != null) {
            admin.close();
        }
        if (kafka != null) {
            kafka.stop();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {RESTORE_COMMIT, COMMIT})
    public void testCommittedTransactionIsCommittedAgainAndVisibleOnce(String method)
            throws Exception {
        OpenTransaction txn = writeOpenTransaction("restore-committed-" + method, 3, 60000);
        committer.commit(oneCheckpoint(txn.info));
        // The commit after checkpoint completion ran; the recovery commits the same info again.
        commitRestored(method, oneCheckpoint(txn.info));
        commitRestored(method, oneCheckpoint(txn.info));
        Assertions.assertEquals(3, committedRows(txn));
    }

    @ParameterizedTest
    @ValueSource(strings = {RESTORE_COMMIT, COMMIT})
    public void testOpenTransactionIsCommittedOnRestore(String method) throws Exception {
        OpenTransaction txn = writeOpenTransaction("restore-open-" + method, 2, 60000);
        // The commit after checkpoint completion never ran (failed or lost with its worker).
        commitRestored(method, oneCheckpoint(txn.info));
        Assertions.assertEquals(2, committedRows(txn));
    }

    @ParameterizedTest
    @ValueSource(strings = {RESTORE_COMMIT, COMMIT})
    public void testAbortedTransactionFailsTheRestore(String method) throws Exception {
        OpenTransaction txn = writeOpenTransaction("restore-aborted-" + method, 2, 60000);
        committer.abort(oneCheckpoint(txn.info));
        Assertions.assertThrows(
                IOException.class, () -> commitRestored(method, oneCheckpoint(txn.info)));
        Assertions.assertEquals(0, committedRows(txn));
    }

    @ParameterizedTest
    @ValueSource(strings = {RESTORE_COMMIT, COMMIT})
    public void testTimedOutTransactionFailsTheRestore(String method) throws Exception {
        OpenTransaction txn =
                writeOpenTransaction("restore-timed-out-" + method, 2, TRANSACTION_TIMEOUT_MS);
        // Past transaction.timeout.ms the broker aborts the transaction and fences its epoch.
        awaitTransactionState("restore-timed-out-" + method, TransactionState.COMPLETE_ABORT);
        Assertions.assertThrows(
                IOException.class, () -> commitRestored(method, oneCheckpoint(txn.info)));
        Assertions.assertEquals(0, committedRows(txn));
    }

    @ParameterizedTest
    @ValueSource(strings = {RESTORE_COMMIT, COMMIT})
    public void testExpiredAbortedTransactionFailsTheRestore(String method) throws Exception {
        OpenTransaction txn = writeOpenTransaction("restore-expired-aborted-" + method, 2, 60000);
        committer.abort(oneCheckpoint(txn.info));
        // Past transactional.id.expiration.ms the broker forgets the producer id of the id.
        awaitTransactionalIdExpired("restore-expired-aborted-" + method);
        IOException e =
                Assertions.assertThrows(
                        IOException.class, () -> commitRestored(method, oneCheckpoint(txn.info)));
        Assertions.assertTrue(e.getMessage().contains("no longer known"), e.getMessage());
        Assertions.assertEquals(0, committedRows(txn));
    }

    @ParameterizedTest
    @ValueSource(strings = {RESTORE_COMMIT, COMMIT})
    public void testExpiredCommittedTransactionFailsTheRestore(String method) throws Exception {
        OpenTransaction txn = writeOpenTransaction("restore-expired-committed-" + method, 2, 60000);
        committer.commit(oneCheckpoint(txn.info));
        awaitTransactionalIdExpired("restore-expired-committed-" + method);
        // The broker answers as for the aborted case, so it cannot be told apart.
        IOException e =
                Assertions.assertThrows(
                        IOException.class, () -> commitRestored(method, oneCheckpoint(txn.info)));
        Assertions.assertTrue(e.getMessage().contains("no longer known"), e.getMessage());
        Assertions.assertEquals(2, committedRows(txn));
    }

    @ParameterizedTest
    @ValueSource(strings = {RESTORE_COMMIT, COMMIT})
    public void testRestoredWriterKeepsTwoPendingCheckpoints(String method) throws Exception {
        // Flink 1.13 commits restored transactions with the next checkpoint, so checkpoint 3 can
        // hold the pending commits of 2 and 3. Transaction 4 belongs to no checkpoint.
        OpenTransaction second = writeOpenTransaction("restore-pending-" + method + "-2", 2, 60000);
        OpenTransaction third = writeOpenTransaction("restore-pending-" + method + "-3", 3, 60000);
        OpenTransaction fourth = writeOpenTransaction("restore-pending-" + method + "-4", 1, 60000);
        Properties properties = new Properties();
        properties.putAll(second.info.getKafkaProperties());
        // What KafkaSinkWriter does with the writer state of checkpoint 3.
        new KafkaTransactionSender<String, String>("restore-pending-" + method, properties)
                .abortTransaction(4);
        commitRestored(method, oneCheckpoint(second.info));
        commitRestored(method, oneCheckpoint(third.info));
        Assertions.assertEquals(2, committedRows(second));
        Assertions.assertEquals(3, committedRows(third));
        Assertions.assertEquals(0, committedRows(fourth));
    }

    /** Commits the transactions of a restored checkpoint the way the given engine route does. */
    private void commitRestored(String method, List<KafkaAggregatedCommitInfo> checkpoint)
            throws IOException {
        if (RESTORE_COMMIT.equals(method)) {
            committer.restoreCommit(checkpoint);
        } else {
            committer.commit(checkpoint);
        }
    }

    /** A transaction left open by a writer: its commit information and its last offset. */
    private static final class OpenTransaction {
        private final String transactionId;
        private final KafkaCommitInfo info;
        private final long lastOffset;

        private OpenTransaction(String transactionId, KafkaCommitInfo info, long lastOffset) {
            this.transactionId = transactionId;
            this.info = info;
            this.lastOffset = lastOffset;
        }
    }

    /**
     * Writes rows in a transaction and keeps it open, as {@code KafkaSinkWriter#prepareCommit}
     * does, and returns the commit information it would put into the checkpoint with the offset of
     * its last row. The producer is force-closed so it does not abort the transaction, like a
     * writer whose worker stopped.
     */
    private OpenTransaction writeOpenTransaction(String transactionId, int rows, int timeoutMs)
            throws Exception {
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
        long lastOffset = -1;
        for (int i = 0; i < rows; i++) {
            lastOffset =
                    producer.send(
                                    new ProducerRecord<>(
                                            TOPIC, transactionId, transactionId + "-" + i))
                            .get(30, TimeUnit.SECONDS)
                            .offset();
        }
        KafkaCommitInfo info =
                new KafkaCommitInfo(
                        transactionId,
                        properties,
                        producer.getProducerId(),
                        producer.getEpoch(),
                        producer.isTxnStarted());
        producer.close(Duration.ZERO);
        return new OpenTransaction(transactionId, info, lastOffset);
    }

    private void awaitTransactionState(String transactionId, TransactionState state) {
        await().atMost(60, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        state,
                                        admin.describeTransactions(
                                                        Collections.singleton(transactionId))
                                                .description(transactionId)
                                                .get(10, TimeUnit.SECONDS)
                                                .state()));
    }

    private void awaitTransactionalIdExpired(String transactionId) {
        await().atMost(ID_EXPIRATION_MS + 60000, TimeUnit.MILLISECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .until(
                        () -> {
                            try {
                                admin.describeTransactions(Collections.singleton(transactionId))
                                        .description(transactionId)
                                        .get(10, TimeUnit.SECONDS);
                                return false;
                            } catch (ExecutionException e) {
                                return e.getCause() instanceof TransactionalIdNotFoundException;
                            }
                        });
    }

    /**
     * Rows of the transaction that a read_committed consumer sees. It first waits until the last
     * stable offset is past the transaction's last row, so the broker has decided the transaction,
     * then reads every record below that offset.
     */
    private int committedRows(OpenTransaction txn) {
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
            // With read_committed, the end offset is the last stable offset.
            AtomicLong lastStableOffset = new AtomicLong();
            await().atMost(60, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                lastStableOffset.set(
                                        consumer.endOffsets(Collections.singleton(partition))
                                                .get(partition));
                                return lastStableOffset.get() > txn.lastOffset;
                            });
            consumer.seekToBeginning(Collections.singletonList(partition));
            await().atMost(60, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                for (ConsumerRecord<String, String> record :
                                        consumer.poll(Duration.ofMillis(500))) {
                                    if (record.offset() < lastStableOffset.get()
                                            && txn.transactionId.equals(record.key())) {
                                        rows.add(record.value());
                                    }
                                }
                                return consumer.position(partition) >= lastStableOffset.get();
                            });
        }
        return rows.size();
    }

    private static List<KafkaAggregatedCommitInfo> oneCheckpoint(KafkaCommitInfo commitInfo) {
        return Collections.singletonList(
                new KafkaAggregatedCommitInfo(Collections.singletonList(commitInfo)));
    }
}
