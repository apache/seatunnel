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

package org.apache.seatunnel.connectors.seatunnel.rocketmq.sink;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.exception.RocketMqConnectorException;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.serialize.DefaultSeaTunnelRowSerializer;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.serialize.SeaTunnelRowSerializer;

import org.apache.rocketmq.common.message.Message;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

public class RocketMqSinkWriter implements SinkWriter<SeaTunnelRow, Void, Void> {
    private final ProducerMetadata producerMetadata;
    private final SeaTunnelRowSerializer seaTunnelRowSerializer;
    private final RocketMqProducerSender rocketMqProducerSender;

    public RocketMqSinkWriter(
            ProducerMetadata producerMetadata, SeaTunnelRowType seaTunnelRowType) {
        this(producerMetadata, seaTunnelRowType, createSender(producerMetadata));
        // Set `rocketmq.client.logUseSlf4j` to `true` to avoid create many
        // `AsyncAppender-Dispatcher-Thread`
        System.setProperty("rocketmq.client.logUseSlf4j", "true");
    }

    RocketMqSinkWriter(
            ProducerMetadata producerMetadata,
            SeaTunnelRowType seaTunnelRowType,
            RocketMqProducerSender rocketMqProducerSender) {
        this.producerMetadata = producerMetadata;
        this.seaTunnelRowSerializer = getSerializer(seaTunnelRowType);
        this.rocketMqProducerSender = rocketMqProducerSender;
    }

    private static RocketMqProducerSender createSender(ProducerMetadata producerMetadata) {
        return producerMetadata.isExactlyOnce()
                ? new RocketMqTransactionSender(producerMetadata.getConfiguration())
                : new RocketMqNoTransactionSender(
                        producerMetadata.getConfiguration(), producerMetadata.isSync());
    }

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        Message message = seaTunnelRowSerializer.serializeRow(element);
        rocketMqProducerSender.send(message);
    }

    /** Waits for the messages sent so far, so that a checkpoint only covers accepted messages. */
    @Override
    public Optional<Void> prepareCommit() {
        rocketMqProducerSender.flush();
        return Optional.empty();
    }

    /**
     * Called by Spark when a write or {@link #prepareCommit()} fails, and by Zeta when a checkpoint
     * fails. Spark does not call {@link #close()} after it, so the threads of the producer would
     * keep a local Spark job running after it failed.
     */
    @Override
    public void abortPrepare() {
        rocketMqProducerSender.abort();
    }

    @Override
    public void close() throws IOException {
        if (this.rocketMqProducerSender != null) {
            try {
                this.rocketMqProducerSender.close();
            } catch (Exception e) {
                throw new RocketMqConnectorException(
                        CommonErrorCodeDeprecated.WRITER_OPERATION_FAILED,
                        "Close RocketMq sink writer error",
                        e);
            }
        }
    }

    private SeaTunnelRowSerializer<byte[], byte[]> getSerializer(
            SeaTunnelRowType seaTunnelRowType) {
        return new DefaultSeaTunnelRowSerializer(
                producerMetadata.getTopic(),
                producerMetadata.getTag(),
                getPartitionKeyFields(seaTunnelRowType),
                seaTunnelRowType,
                producerMetadata.getFormat(),
                producerMetadata.getFieldDelimiter());
    }

    private List<String> getPartitionKeyFields(SeaTunnelRowType seaTunnelRowType) {
        if (producerMetadata.getPartitionKeyFields() == null) {
            return Collections.emptyList();
        }
        List<String> partitionKeyFields = producerMetadata.getPartitionKeyFields();
        // Check whether the key exists
        List<String> rowTypeFieldNames = Arrays.asList(seaTunnelRowType.getFieldNames());
        for (String partitionKeyField : partitionKeyFields) {
            if (!rowTypeFieldNames.contains(partitionKeyField)) {
                throw new RocketMqConnectorException(
                        CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                        String.format(
                                "Partition key field not found: %s, rowType: %s",
                                partitionKeyField, rowTypeFieldNames));
            }
        }
        return partitionKeyFields;
    }
}
