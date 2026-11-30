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
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSemantics;
import org.apache.seatunnel.connectors.seatunnel.kafka.exception.KafkaConnectorException;
import org.apache.seatunnel.connectors.seatunnel.kafka.serialize.SeaTunnelRowSerializer;
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.kafka.state.KafkaSinkState;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;

import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSinkOptions.ASSIGN_PARTITIONS;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSinkOptions.BOOTSTRAP_SERVERS;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSinkOptions.KAFKA_CONFIG;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSinkOptions.MERGE_UPDATE_EVENT;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSinkOptions.SEMANTICS;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSinkOptions.TRANSACTION_PREFIX;

/** KafkaSinkWriter is a sink writer that will write {@link SeaTunnelRow} to Kafka. */
@Slf4j
public class KafkaSinkWriter implements SinkWriter<SeaTunnelRow, KafkaCommitInfo, KafkaSinkState> {

    private final SinkWriter.Context context;

    private String transactionPrefix;
    private long lastCheckpointId = 0;
    // Once an operation fails or is aborted, close must only release resources.
    private boolean failed;
    private SeaTunnelRowType seaTunnelRowType;

    private final KafkaProduceSender<byte[], byte[]> kafkaProducerSender;
    private final SeaTunnelRowSerializer<byte[], byte[]> seaTunnelRowSerializer;
    private final KafkaCanalUpdateBuffer canalUpdateBuffer;

    public KafkaSinkWriter(
            SinkWriter.Context context,
            SeaTunnelRowType seaTunnelRowType,
            ReadonlyConfig pluginConfig,
            List<KafkaSinkState> kafkaStates) {
        this(context, seaTunnelRowType, pluginConfig, kafkaStates, null);
    }

    /** Injects the transport for writer lifecycle tests; production uses the configured sender. */
    KafkaSinkWriter(
            SinkWriter.Context context,
            SeaTunnelRowType seaTunnelRowType,
            ReadonlyConfig pluginConfig,
            List<KafkaSinkState> kafkaStates,
            KafkaProduceSender<byte[], byte[]> sender) {
        this.context = context;
        this.seaTunnelRowType = seaTunnelRowType;
        this.canalUpdateBuffer =
                Boolean.TRUE.equals(pluginConfig.get(MERGE_UPDATE_EVENT))
                        ? new KafkaCanalUpdateBuffer(
                                context.getIndexOfSubtask(), context.getNumberOfParallelSubtasks())
                        : null;
        this.seaTunnelRowSerializer = KafkaSinkSerializer.create(pluginConfig, seaTunnelRowType);

        if (pluginConfig.get(TRANSACTION_PREFIX) != null) {
            this.transactionPrefix = pluginConfig.get(TRANSACTION_PREFIX);
            if (context.getNumberOfParallelSubtasks() > 1) {
                this.transactionPrefix += "-subtask-" + context.getIndexOfSubtask();
            }
        } else {
            this.transactionPrefix = "SeaTunnel-" + UUID.randomUUID();
        }

        // Existing checkpoints keep their original transaction IDs so recovery can fence them.
        restoreState(kafkaStates);
        if (!kafkaStates.isEmpty()
                && context.getNumberOfParallelSubtasks() > 1
                && pluginConfig.get(TRANSACTION_PREFIX) != null
                && pluginConfig.get(TRANSACTION_PREFIX).equals(transactionPrefix)
                && KafkaSemantics.EXACTLY_ONCE.equals(getKafkaSemantics(pluginConfig))) {
            log.warn(
                    "Restored Kafka writers retain a shared legacy transaction prefix. "
                            + "Parallel writers may still fence each other. Plan a restart without "
                            + "the old sink state and reconcile source offsets before migration; "
                            + "recovery must retain the old IDs to fence unfinished transactions.");
        }
        if (KafkaSemantics.EXACTLY_ONCE.equals(getKafkaSemantics(pluginConfig))) {
            this.kafkaProducerSender =
                    sender != null
                            ? sender
                            : new KafkaTransactionSender<>(
                                    this.transactionPrefix, getKafkaProperties(pluginConfig));
            // abort all transaction number bigger than current transaction, because they maybe
            // already start
            //  transaction.
            if (!kafkaStates.isEmpty()) {
                this.kafkaProducerSender.abortTransaction(kafkaStates.get(0).getCheckpointId() + 1);
            }
            this.kafkaProducerSender.beginTransaction(
                    generateTransactionId(this.transactionPrefix, this.lastCheckpointId + 1));
        } else {
            this.kafkaProducerSender =
                    sender != null
                            ? sender
                            : new KafkaNoTransactionSender<>(getKafkaProperties(pluginConfig));
        }
    }

    /** Serializes once, then buffers only an opt-in Canal before-image until the next event. */
    @Override
    public void write(SeaTunnelRow element) {
        try {
            ProducerRecord<byte[], byte[]> producerRecord =
                    seaTunnelRowSerializer.serializeRow(element);
            if (canalUpdateBuffer == null) {
                kafkaProducerSender.send(producerRecord);
            } else {
                canalUpdateBuffer.write(
                        element.getRowKind(),
                        element.getTableId(),
                        producerRecord,
                        kafkaProducerSender::send);
            }
        } catch (RuntimeException | Error e) {
            failed = true;
            throw e;
        }
    }

    /**
     * Captures pending Canal bytes alongside transport state before beginning the next transaction.
     */
    @Override
    public List<KafkaSinkState> snapshotState(long checkpointId) {
        try {
            List<KafkaSinkState> states =
                    new ArrayList<>(kafkaProducerSender.snapshotState(checkpointId));
            if (canalUpdateBuffer != null) {
                byte[] pending = canalUpdateBuffer.snapshot();
                if (states.isEmpty()) {
                    states.add(
                            new KafkaSinkState(
                                    null,
                                    transactionPrefix,
                                    checkpointId,
                                    new Properties(),
                                    pending));
                } else {
                    KafkaSinkState state = states.get(0);
                    states.set(
                            0,
                            new KafkaSinkState(
                                    state.getTransactionId(),
                                    state.getTransactionIdPrefix(),
                                    state.getCheckpointId(),
                                    state.getKafkaProperties(),
                                    pending));
                }
            }
            this.lastCheckpointId = checkpointId;
            this.kafkaProducerSender.beginTransaction(
                    generateTransactionId(this.transactionPrefix, this.lastCheckpointId + 1));
            return states;
        } catch (RuntimeException | Error e) {
            failed = true;
            throw e;
        }
    }

    @Override
    public Optional<KafkaCommitInfo> prepareCommit() {
        try {
            return kafkaProducerSender.prepareCommit();
        } catch (RuntimeException | Error e) {
            failed = true;
            throw e;
        }
    }

    @Override
    public void abortPrepare() {
        failed = true;
        kafkaProducerSender.abortTransaction();
    }

    /**
     * Releases the transport. A known write/checkpoint failure or abort must not be replaced by an
     * unmatched-image error; otherwise incomplete input remains an explicit failure. The writer API
     * does not identify upstream cancellation, so it cannot classify every close as normal
     * completion.
     */
    @Override
    public void close() {
        try {
            kafkaProducerSender.close();
            if (canalUpdateBuffer != null && !failed) {
                canalUpdateBuffer.checkComplete();
            }
        } catch (Exception e) {
            throw new KafkaConnectorException(
                    CommonErrorCodeDeprecated.WRITER_OPERATION_FAILED,
                    "Close kafka sink writer error",
                    e);
        }
    }

    private Properties getKafkaProperties(ReadonlyConfig pluginConfig) {
        Properties kafkaProperties = new Properties();
        if (pluginConfig.get(KAFKA_CONFIG) != null) {
            pluginConfig.get(KAFKA_CONFIG).forEach((key, value) -> kafkaProperties.put(key, value));
        }

        if (pluginConfig.get(ASSIGN_PARTITIONS) != null) {
            kafkaProperties.put(
                    ProducerConfig.PARTITIONER_CLASS_CONFIG,
                    "org.apache.seatunnel.connectors.seatunnel.kafka.sink.MessageContentPartitioner");
            kafkaProperties.put(
                    MessageContentPartitioner.ASSIGN_PARTITIONS_CONFIG,
                    pluginConfig.get(ASSIGN_PARTITIONS));
        }

        kafkaProperties.put(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, pluginConfig.get(BOOTSTRAP_SERVERS));
        kafkaProperties.put(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        kafkaProperties.put(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return kafkaProperties;
    }

    private KafkaSemantics getKafkaSemantics(ReadonlyConfig pluginConfig) {
        if (pluginConfig.get(SEMANTICS) != null) {
            return pluginConfig.get(SEMANTICS);
        }
        return KafkaSemantics.NON;
    }

    protected static String generateTransactionId(String transactionPrefix, long checkpointId) {
        return transactionPrefix + "-" + checkpointId;
    }

    /** Restores pairing and transaction progress before opening any Kafka producer. */
    private void restoreState(List<KafkaSinkState> states) {
        for (KafkaSinkState state : states) {
            if (state.getPendingCanalUpdate() != null) {
                if (canalUpdateBuffer == null) {
                    throw new IllegalArgumentException(
                            "Cannot disable merge_update_event with a pending Canal update");
                }
                canalUpdateBuffer.restore(state.getPendingCanalUpdate());
            }
        }
        if (!states.isEmpty()) {
            this.transactionPrefix = states.get(0).getTransactionIdPrefix();
            this.lastCheckpointId = states.get(0).getCheckpointId();
        }
    }
}
