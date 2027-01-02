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

package org.apache.seatunnel.connectors.seatunnel.kafka.source;

import org.apache.seatunnel.api.serialization.DeserializationSchema;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.common.exception.CommonErrorCode;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordEmitter;
import org.apache.seatunnel.connectors.seatunnel.kafka.config.MessageFormatErrorHandleWay;
import org.apache.seatunnel.format.compatible.kafka.connect.json.CompatibleKafkaConnectDeserializationSchema;
import org.apache.seatunnel.format.compatible.kafka.connect.json.NativeKafkaConnectDeserializationSchema;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

public class KafkaRecordEmitter
        implements RecordEmitter<
                ConsumerRecord<byte[], byte[]>, SeaTunnelRow, KafkaSourceSplitState> {

    private static final Logger logger = LoggerFactory.getLogger(KafkaRecordEmitter.class);
    private final Map<TablePath, ConsumerMetadata> mapMetadata;
    private final MessageFormatErrorHandleWay messageFormatErrorHandleWay;

    public KafkaRecordEmitter(
            Map<TablePath, ConsumerMetadata> mapMetadata,
            MessageFormatErrorHandleWay messageFormatErrorHandleWay) {
        this.mapMetadata = mapMetadata;
        this.messageFormatErrorHandleWay = messageFormatErrorHandleWay;
    }

    @Override
    public void emitRecord(
            ConsumerRecord<byte[], byte[]> consumerRecord,
            Collector<SeaTunnelRow> collector,
            KafkaSourceSplitState splitState)
            throws Exception {
        OutputCollector<SeaTunnelRow> outputCollector = new OutputCollector<>(collector);
        // todo there is an additional loss in this place for non-multi-table scenarios
        ConsumerMetadata consumerMetadata = mapMetadata.get(splitState.getTablePath());
        DeserializationSchema<SeaTunnelRow> deserializationSchema =
                consumerMetadata.getDeserializationSchema();
        if (deserializationSchema instanceof KafkaEventTimeDeserializationSchema) {
            KafkaEventTimeDeserializationSchema eventTimeSchema =
                    (KafkaEventTimeDeserializationSchema) deserializationSchema;
            eventTimeSchema.setCurrentRecordTimestamp(consumerRecord.timestamp());
            if (eventTimeSchema.getDelegate() instanceof KafkaHeadersDeserializationSchema) {
                ((KafkaHeadersDeserializationSchema) eventTimeSchema.getDelegate())
                        .setCurrentRecordHeaders(consumerRecord.headers());
            }
        }
        try {
            if (deserializationSchema instanceof CompatibleKafkaConnectDeserializationSchema) {
                List<String> kafkaHeaderFields = consumerMetadata.getKafkaHeaderFields();
                Collector<SeaTunnelRow> targetCollector =
                        kafkaHeaderFields.isEmpty()
                                ? outputCollector
                                : headerInjectingCollector(
                                        outputCollector,
                                        consumerRecord.headers(),
                                        kafkaHeaderFields);
                ((CompatibleKafkaConnectDeserializationSchema) deserializationSchema)
                        .deserialize(consumerRecord, targetCollector);
            } else if (deserializationSchema instanceof NativeKafkaConnectDeserializationSchema) {
                ((NativeKafkaConnectDeserializationSchema) deserializationSchema)
                        .deserialize(consumerRecord, outputCollector);
            } else {
                deserializationSchema.deserialize(consumerRecord.value(), outputCollector);
            }
        } catch (Exception e) {
            outputCollector.checkDelivery();
            if (this.messageFormatErrorHandleWay == MessageFormatErrorHandleWay.SKIP) {
                logger.warn(
                        "Skipping Kafka record after deserialization failure, topic: {}, partition: {}, offset: {}, error: {}",
                        consumerRecord.topic(),
                        consumerRecord.partition(),
                        consumerRecord.offset(),
                        e.getClass().getSimpleName());
            } else {
                throw failureWithRecordContext(e, consumerRecord);
            }
        }
        outputCollector.checkDelivery();
        // consumerRecord.offset + 1 is the offset commit to Kafka and also the start offset
        // for the next run
        splitState.setCurrentOffset(consumerRecord.offset() + 1);
    }

    private static Exception failureWithRecordContext(
            Exception failure, ConsumerRecord<byte[], byte[]> record) {
        if (!(failure instanceof SeaTunnelRuntimeException)) {
            return failure;
        }
        SeaTunnelRuntimeException error = (SeaTunnelRuntimeException) failure;
        if (error.getSeaTunnelErrorCode() != CommonErrorCode.JSON_OPERATION_FAILED) {
            return failure;
        }
        String format = error.getParams().get("identifier");
        if (!"Canal".equals(format)
                && !"Ogg".equals(format)
                && !"Maxwell".equals(format)
                && !"Debezium".equals(format)) {
            return failure;
        }
        // Both the JSON error and its parser cause can contain values from the CDC record.
        return CommonError.jsonOperationError(
                format,
                String.format(
                        "topic: %s, partition: %d, offset: %d",
                        record.topic(), record.partition(), record.offset()));
    }

    private static Collector<SeaTunnelRow> headerInjectingCollector(
            Collector<SeaTunnelRow> delegate, Headers headers, List<String> headerFieldNames) {
        return new Collector<SeaTunnelRow>() {
            @Override
            public void collect(SeaTunnelRow record) {
                delegate.collect(appendHeaderFields(record, headers, headerFieldNames));
            }

            @Override
            public void collect(SchemaChangeEvent event) {
                delegate.collect(event);
            }

            @Override
            public void markSchemaChangeBeforeCheckpoint() {
                delegate.markSchemaChangeBeforeCheckpoint();
            }

            @Override
            public void markSchemaChangeAfterCheckpoint() {
                delegate.markSchemaChangeAfterCheckpoint();
            }

            @Override
            public Object getCheckpointLock() {
                return delegate.getCheckpointLock();
            }
        };
    }

    private static SeaTunnelRow appendHeaderFields(
            SeaTunnelRow baseRow, Headers headers, List<String> headerFieldNames) {
        Object[] fields = new Object[baseRow.getFields().length + headerFieldNames.size()];
        System.arraycopy(baseRow.getFields(), 0, fields, 0, baseRow.getFields().length);
        for (int i = 0; i < headerFieldNames.size(); i++) {
            Header header = headers.lastHeader(headerFieldNames.get(i));
            fields[baseRow.getFields().length + i] =
                    header != null && header.value() != null
                            ? new String(header.value(), StandardCharsets.UTF_8)
                            : null;
        }
        SeaTunnelRow newRow = new SeaTunnelRow(fields);
        newRow.setRowKind(baseRow.getRowKind());
        newRow.setTableId(baseRow.getTableId());
        newRow.setOptions(baseRow.getOptions());
        return newRow;
    }

    private static class OutputCollector<T> implements Collector<T> {
        private final Collector<T> output;
        private RuntimeException deliveryFailure;

        private OutputCollector(Collector<T> output) {
            this.output = output;
        }

        // A format can wrap a collector exception as a parse error or suppress it entirely.
        // Keep the original failure for this record so neither path commits its offset.
        private void checkDelivery() {
            if (deliveryFailure != null) {
                throw deliveryFailure;
            }
        }

        private void deliver(Runnable action) {
            checkDelivery();
            try {
                action.run();
            } catch (RuntimeException failure) {
                deliveryFailure = failure;
                throw failure;
            }
        }

        @Override
        public void collect(T record) {
            deliver(() -> output.collect(record));
        }

        @Override
        public void collect(SchemaChangeEvent event) {
            deliver(() -> output.collect(event));
        }

        @Override
        public void markSchemaChangeBeforeCheckpoint() {
            deliver(output::markSchemaChangeBeforeCheckpoint);
        }

        @Override
        public void markSchemaChangeAfterCheckpoint() {
            deliver(output::markSchemaChangeAfterCheckpoint);
        }

        @Override
        public Object getCheckpointLock() {
            checkDelivery();
            try {
                return output.getCheckpointLock();
            } catch (RuntimeException failure) {
                deliveryFailure = failure;
                throw failure;
            }
        }
    }
}
