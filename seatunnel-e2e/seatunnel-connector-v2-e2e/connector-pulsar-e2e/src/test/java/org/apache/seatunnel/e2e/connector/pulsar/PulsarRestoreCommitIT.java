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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.pulsar.config.PulsarClientConfig;
import org.apache.seatunnel.connectors.seatunnel.pulsar.exception.PulsarConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.pulsar.exception.PulsarConnectorException;
import org.apache.seatunnel.connectors.seatunnel.pulsar.sink.PulsarSinkCommitter;
import org.apache.seatunnel.connectors.seatunnel.pulsar.sink.PulsarSinkWriter;
import org.apache.seatunnel.connectors.seatunnel.pulsar.state.PulsarCommitInfo;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;

import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.transaction.TxnID;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PulsarContainer;
import org.testcontainers.shaded.org.awaitility.Awaitility;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * What {@link PulsarSinkCommitter#commit} does against a real broker for each state the transaction
 * of a restored checkpoint can be in. Zeta commits that transaction again on every restore, and the
 * broker forgets a transaction as soon as it ends: one that is already committed must be skipped
 * and stay visible once, and one that is still open must be committed. One the broker aborted at
 * the transaction timeout is skipped as well and its rows stay invisible, because the broker
 * answers for it exactly as for a committed one.
 *
 * <p>The committer cannot save the rows of a timed-out transaction, so {@link PulsarSinkWriter} has
 * to keep such a transaction out of a checkpoint: it fails the checkpoint instead.
 */
public class PulsarRestoreCommitIT extends TestSuiteBase implements TestResource {

    /** The other tests of this module run a broker that is too old for transactions. */
    private static final String PULSAR_IMAGE_NAME = "apachepulsar/pulsar:4.0.6";

    private static final String PULSAR_HOST = "pulsar.e2e.restore.commit";
    private static final String PULSAR_MEM = "-Xms512m -Xmx512m -XX:MaxDirectMemorySize=512m";

    private static final int TRANSACTION_TIMEOUT_SECONDS = 600;

    /** Short enough for the broker to abort the transaction within the test. */
    private static final int SHORT_TRANSACTION_TIMEOUT_SECONDS = 5;

    /** Sent outside any transaction after the rows, so a reader knows where a topic ends. */
    private static final String END_OF_TOPIC = "end-of-topic";

    private static final int RECEIVE_TIMEOUT_SECONDS = 60;

    private PulsarContainer pulsarContainer;
    private PulsarClient client;
    private PulsarAdmin admin;
    private PulsarSinkCommitter committer;

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        pulsarContainer =
                PulsarContainerSupport.startPulsarContainer(
                        dockerClient,
                        PULSAR_IMAGE_NAME,
                        NETWORK,
                        PULSAR_HOST,
                        Duration.ofSeconds(400),
                        container ->
                                container.withTransactions().withEnv("PULSAR_MEM", PULSAR_MEM));
        client =
                PulsarClient.builder()
                        .serviceUrl(pulsarContainer.getPulsarBrokerUrl())
                        .enableTransaction(true)
                        .build();
        admin = PulsarAdmin.builder().serviceHttpUrl(pulsarContainer.getHttpServiceUrl()).build();
        committer =
                new PulsarSinkCommitter(
                        PulsarClientConfig.builder()
                                .serviceUrl(pulsarContainer.getPulsarBrokerUrl())
                                .build());
    }

    @AfterAll
    @Override
    public void tearDown() throws Exception {
        if (admin != null) {
            admin.close();
        }
        if (client != null) {
            client.close();
        }
        if (pulsarContainer != null) {
            pulsarContainer.close();
        }
    }

    @Test
    public void testCommittedTransactionIsSkippedAndVisibleOnce() throws Exception {
        String topic = "restore-committed";
        List<PulsarCommitInfo> checkpoint =
                writeOpenTransaction(topic, 3, TRANSACTION_TIMEOUT_SECONDS);
        committer.commit(checkpoint);
        // The commit after checkpoint completion ran; every restore commits the same info again.
        committer.commit(checkpoint);
        committer.commit(checkpoint);
        Assertions.assertEquals(Arrays.asList("row-0", "row-1", "row-2"), visibleRows(topic));
    }

    @Test
    public void testOpenTransactionIsCommittedOnRestore() throws Exception {
        String topic = "restore-open";
        List<PulsarCommitInfo> checkpoint =
                writeOpenTransaction(topic, 2, TRANSACTION_TIMEOUT_SECONDS);
        // The commit after checkpoint completion never ran (failed or lost with its worker).
        committer.commit(checkpoint);
        Assertions.assertEquals(Arrays.asList("row-0", "row-1"), visibleRows(topic));
    }

    @Test
    public void testTransactionAbortedAtItsTimeoutIsSkipped() throws Exception {
        String topic = "restore-timed-out";
        List<PulsarCommitInfo> checkpoint =
                writeOpenTransaction(topic, 2, SHORT_TRANSACTION_TIMEOUT_SECONDS);
        // Past the transaction timeout the broker aborts the transaction and forgets it.
        awaitForgottenByBroker(checkpoint.get(0).getTxnID());
        // The broker answers as for a committed transaction, so the two cannot be told apart.
        committer.commit(checkpoint);
        Assertions.assertEquals(Collections.emptyList(), visibleRows(topic));
    }

    @Test
    public void testWriterFailsTheCheckpointWhenItsTransactionTimedOut() throws Exception {
        String topic = "writer-timed-out";
        PulsarSinkWriter writer = newExactlyOnceWriter(topic, SHORT_TRANSACTION_TIMEOUT_SECONDS);
        try {
            writer.write(new SeaTunnelRow(new Object[] {"row-0"}));
            writer.write(new SeaTunnelRow(new Object[] {"row-1"}));
            // While the transaction is open a checkpoint gets it as its commit info.
            TxnID txnID = writer.prepareCommit().get().getTxnID();
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .until(() -> admin.topics().getStats(topic).getMsgInCounter() >= 2);
            awaitForgottenByBroker(txnID);
            // The client notices the timeout on a timer of its own, a moment after the broker.
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertThrows(
                                            PulsarConnectorException.class, writer::prepareCommit));
            PulsarConnectorException failure =
                    Assertions.assertThrows(PulsarConnectorException.class, writer::prepareCommit);
            Assertions.assertEquals(
                    PulsarConnectorErrorCode.TRANSACTION_NOT_OPEN, failure.getSeaTunnelErrorCode());
            Assertions.assertTrue(
                    failure.getMessage().contains(txnID.toString()), failure.getMessage());
            // The broker dropped both rows: a checkpoint completed here would have lost them.
            Assertions.assertEquals(Collections.emptyList(), visibleRows(topic));
        } finally {
            writer.close();
        }
    }

    private PulsarSinkWriter newExactlyOnceWriter(String topic, int timeoutSeconds) {
        Map<String, Object> options = new HashMap<>();
        options.put("topic", topic);
        options.put("format", "json");
        options.put("semantics", "EXACTLY_ONCE");
        options.put("transaction_timeout", timeoutSeconds);
        return new PulsarSinkWriter(
                null,
                PulsarClientConfig.builder()
                        .serviceUrl(pulsarContainer.getPulsarBrokerUrl())
                        .build(),
                new SeaTunnelRowType(
                        new String[] {"name"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE}),
                ReadonlyConfig.fromMap(options),
                Collections.emptyList());
    }

    /** Writes rows in a new transaction and leaves it open, as a writer does at a checkpoint. */
    private List<PulsarCommitInfo> writeOpenTransaction(String topic, int rows, int timeoutSeconds)
            throws Exception {
        try (Producer<String> producer =
                client.newProducer(Schema.STRING)
                        .topic(topic)
                        .sendTimeout(0, TimeUnit.SECONDS)
                        .create()) {
            Transaction transaction =
                    client.newTransaction()
                            .withTransactionTimeout(timeoutSeconds, TimeUnit.SECONDS)
                            .build()
                            .get();
            for (int i = 0; i < rows; i++) {
                producer.newMessage(transaction).value("row-" + i).send();
            }
            return Collections.singletonList(new PulsarCommitInfo(transaction.getTxnID()));
        }
    }

    private void awaitForgottenByBroker(TxnID txnID) {
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .until(
                        () -> {
                            try {
                                admin.transactions().getTransactionMetadata(txnID);
                                return false;
                            } catch (PulsarAdminException.NotFoundException e) {
                                return true;
                            }
                        });
    }

    /**
     * Reads the topic from its start up to a marker sent now. A reader gets the rows of a committed
     * transaction only, and nothing behind a transaction that is still open.
     */
    private List<String> visibleRows(String topic) throws Exception {
        try (Producer<String> producer = client.newProducer(Schema.STRING).topic(topic).create()) {
            producer.send(END_OF_TOPIC);
        }
        List<String> rows = new ArrayList<>();
        try (Consumer<String> consumer =
                client.newConsumer(Schema.STRING)
                        .topic(topic)
                        .subscriptionName("restore-commit")
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe()) {
            while (true) {
                Message<String> message =
                        consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                Assertions.assertNotNull(
                        message, "The end marker of topic " + topic + " did not arrive");
                if (END_OF_TOPIC.equals(message.getValue())) {
                    return rows;
                }
                rows.add(message.getValue());
            }
        }
    }
}
