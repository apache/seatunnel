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

package org.apache.seatunnel.connectors.seatunnel.kafka.serialize;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.SerializationSchema;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.kafka.config.MessageFormat;
import org.apache.seatunnel.connectors.seatunnel.kafka.exception.KafkaConnectorException;
import org.apache.seatunnel.format.avro.AvroFormatOptions;
import org.apache.seatunnel.format.avro.AvroSerializationSchema;
import org.apache.seatunnel.format.avro.exception.AvroFormatErrorCode;
import org.apache.seatunnel.format.avro.exception.SeaTunnelAvroFormatException;
import org.apache.seatunnel.format.compatible.debezium.json.CompatibleDebeziumJsonDeserializationSchema;
import org.apache.seatunnel.format.compatible.debezium.json.CompatibleDebeziumJsonSerializationSchema;
import org.apache.seatunnel.format.json.JsonSerializationSchema;
import org.apache.seatunnel.format.json.canal.CanalJsonSerializationSchema;
import org.apache.seatunnel.format.json.debezium.DebeziumJsonSerializationSchema;
import org.apache.seatunnel.format.json.exception.SeaTunnelJsonFormatException;
import org.apache.seatunnel.format.json.maxwell.MaxWellJsonSerializationSchema;
import org.apache.seatunnel.format.json.ogg.OggJsonSerializationSchema;
import org.apache.seatunnel.format.protobuf.ProtobufSerializationSchema;
import org.apache.seatunnel.format.text.TextSerializationSchema;

import org.apache.commons.collections4.MapUtils;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;

import lombok.RequiredArgsConstructor;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaBaseConstants.HEADERS;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaBaseConstants.KEY;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaBaseConstants.PARTITION;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaBaseConstants.TIMESTAMP;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaBaseConstants.VALUE;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaBaseOptions.PROTOBUF_MESSAGE_NAME;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaBaseOptions.PROTOBUF_SCHEMA;

@RequiredArgsConstructor
public class DefaultSeaTunnelRowSerializer implements SeaTunnelRowSerializer {
    private final Function<SeaTunnelRow, String> topicExtractor;
    private final Function<SeaTunnelRow, Integer> partitionExtractor;
    private final Function<SeaTunnelRow, Long> timestampExtractor;
    private final Function<SeaTunnelRow, byte[]> keyExtractor;
    private final Function<SeaTunnelRow, byte[]> valueExtractor;
    private final Function<SeaTunnelRow, Iterable<Header>> headersExtractor;

    @Override
    public ProducerRecord serializeRow(SeaTunnelRow row) {
        return new ProducerRecord(
                topicExtractor.apply(row),
                partitionExtractor.apply(row),
                timestampExtractor.apply(row),
                keyExtractor.apply(row),
                valueExtractor.apply(row),
                headersExtractor.apply(row));
    }

    public static DefaultSeaTunnelRowSerializer create(
            String topic, MessageFormat format, SeaTunnelRowType rowType) {
        return new DefaultSeaTunnelRowSerializer(
                topicExtractor(topic, rowType, format),
                partitionNativeExtractor(rowType),
                timestampExtractor(rowType),
                keyExtractor(rowType),
                valueExtractor(rowType),
                headersExtractor(rowType));
    }

    public static DefaultSeaTunnelRowSerializer createWithPartitionAndTimestampFields(
            String topic,
            MessageFormat format,
            SeaTunnelRowType rowType,
            String delimiter,
            ReadonlyConfig pluginConfig) {
        return new DefaultSeaTunnelRowSerializer(
                topicExtractor(topic, rowType, format),
                partitionNativeExtractor(rowType),
                timestampExtractor(rowType),
                keyExtractor(null, rowType, format, null, null),
                valueExtractor(rowType, format, delimiter, pluginConfig),
                headersExtractor());
    }

    public static DefaultSeaTunnelRowSerializer create(
            String topic,
            SeaTunnelRowType rowType,
            MessageFormat format,
            String delimiter,
            ReadonlyConfig pluginConfig) {
        return new DefaultSeaTunnelRowSerializer(
                topicExtractor(topic, rowType, format),
                partitionExtractor(null),
                timestampExtractor(),
                keyExtractor(null, rowType, format, delimiter, pluginConfig),
                valueExtractor(rowType, format, delimiter, pluginConfig),
                headersExtractor(null, rowType));
    }

    public static DefaultSeaTunnelRowSerializer create(
            String topic,
            Integer partition,
            SeaTunnelRowType rowType,
            MessageFormat format,
            String delimiter,
            ReadonlyConfig pluginConfig) {
        return create(topic, partition, null, null, rowType, format, delimiter, pluginConfig);
    }

    public static DefaultSeaTunnelRowSerializer create(
            String topic,
            Integer partition,
            List<String> headerFields,
            List<String> messageValueFields,
            SeaTunnelRowType rowType,
            MessageFormat format,
            String delimiter,
            ReadonlyConfig pluginConfig) {
        return new DefaultSeaTunnelRowSerializer(
                topicExtractor(topic, rowType, format),
                partitionExtractor(partition),
                timestampExtractor(),
                keyExtractor(null, rowType, format, delimiter, pluginConfig),
                valueExtractor(
                        headerFields, messageValueFields, rowType, format, delimiter, pluginConfig),
                headersExtractor(headerFields, rowType));
    }

    public static DefaultSeaTunnelRowSerializer create(
            String topic,
            List<String> keyFields,
            SeaTunnelRowType rowType,
            MessageFormat format,
            String delimiter,
            ReadonlyConfig pluginConfig) {
        return create(topic, keyFields, null, null, rowType, format, delimiter, pluginConfig);
    }

    public static DefaultSeaTunnelRowSerializer create(
            String topic,
            List<String> keyFields,
            List<String> headerFields,
            List<String> messageValueFields,
            SeaTunnelRowType rowType,
            MessageFormat format,
            String delimiter,
            ReadonlyConfig pluginConfig) {
        return new DefaultSeaTunnelRowSerializer(
                topicExtractor(topic, rowType, format),
                partitionExtractor(null),
                timestampExtractor(),
                keyExtractor(keyFields, rowType, format, delimiter, pluginConfig),
                valueExtractor(
                        headerFields, messageValueFields, rowType, format, delimiter, pluginConfig),
                headersExtractor(headerFields, rowType));
    }

    private static Function<SeaTunnelRow, Integer> partitionNativeExtractor(
            SeaTunnelRowType rowType) {
        return row -> (Integer) row.getField(rowType.indexOf(PARTITION));
    }

    private static Function<SeaTunnelRow, Integer> partitionExtractor(Integer partition) {
        return row -> partition;
    }

    private static Function<SeaTunnelRow, Long> timestampExtractor() {
        return row -> null;
    }

    private static Function<SeaTunnelRow, Long> timestampExtractor(SeaTunnelRowType rowType) {
        return row -> (Long) row.getField(rowType.indexOf(TIMESTAMP));
    }

    private static Function<SeaTunnelRow, Iterable<Header>> headersExtractor() {
        return row -> null;
    }

    private static Function<SeaTunnelRow, Iterable<Header>> headersExtractor(
            SeaTunnelRowType rowType) {

        return row ->
                convertToKafkaHeaders((Map<String, String>) row.getField(rowType.indexOf(HEADERS)));
    }

    private static Function<SeaTunnelRow, Iterable<Header>> headersExtractor(
            List<String> headerFields, SeaTunnelRowType rowType) {
        if (headerFields == null || headerFields.isEmpty()) {
            return row -> null;
        }

        int[] headerFieldIndexes = new int[headerFields.size()];
        for (int i = 0; i < headerFields.size(); i++) {
            headerFieldIndexes[i] = rowType.indexOf(headerFields.get(i));
        }

        return row -> {
            RecordHeaders kafkaHeaders = new RecordHeaders();
            for (int i = 0; i < headerFields.size(); i++) {
                String headerName = headerFields.get(i);
                Object headerValue = row.getField(headerFieldIndexes[i]);

                if (headerValue == null) {
                    kafkaHeaders.add(new RecordHeader(headerName, null));
                } else {
                    kafkaHeaders.add(
                            new RecordHeader(
                                    headerName,
                                    headerValue.toString().getBytes(StandardCharsets.UTF_8)));
                }
            }
            return kafkaHeaders.iterator().hasNext() ? kafkaHeaders : null;
        };
    }

    private static Function<SeaTunnelRow, String> topicExtractor(
            String topic, SeaTunnelRowType rowType, MessageFormat format) {
        if ((MessageFormat.COMPATIBLE_DEBEZIUM_JSON.equals(format)
                        || MessageFormat.NATIVE.equals(format))
                && topic == null) {
            int topicFieldIndex =
                    rowType.indexOf(CompatibleDebeziumJsonDeserializationSchema.FIELD_TOPIC);
            return row -> row.getField(topicFieldIndex).toString();
        }

        String regex = "\\$\\{(.*?)\\}";
        Pattern pattern = Pattern.compile(regex, Pattern.DOTALL);
        Matcher matcher = pattern.matcher(topic);
        boolean isExtractTopic = matcher.find();
        if (!isExtractTopic) {
            return row -> topic;
        }

        String topicField = matcher.group(1);
        List<String> fieldNames = Arrays.asList(rowType.getFieldNames());
        if (!fieldNames.contains(topicField)) {
            throw new KafkaConnectorException(
                    CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                    String.format("Field name { %s } is not found!", topic));
        }
        int topicFieldIndex = rowType.indexOf(topicField);
        return row -> {
            Object topicFieldValue = row.getField(topicFieldIndex);
            if (topicFieldValue == null) {
                throw new KafkaConnectorException(
                        CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT, "The column value is empty!");
            }
            return topicFieldValue.toString();
        };
    }

    private static Function<SeaTunnelRow, byte[]> keyExtractor(
            List<String> keyFields,
            SeaTunnelRowType rowType,
            MessageFormat format,
            String delimiter,
            ReadonlyConfig pluginConfig) {
        if (MessageFormat.COMPATIBLE_DEBEZIUM_JSON.equals(format)) {
            CompatibleDebeziumJsonSerializationSchema serializationSchema =
                    new CompatibleDebeziumJsonSerializationSchema(rowType, true);
            return row -> serializationSchema.serialize(row);
        }

        if (keyFields == null || keyFields.isEmpty()) {
            return row -> null;
        }

        SeaTunnelRowType keyType = createKeyType(keyFields, rowType);
        Function<SeaTunnelRow, SeaTunnelRow> keyRowExtractor =
                createKeyRowExtractor(keyType, rowType);
        SerializationSchema serializationSchema =
                createSerializationSchema(keyType, format, delimiter, true, pluginConfig);
        return row -> serializationSchema.serialize(keyRowExtractor.apply(row));
    }

    private static Function<SeaTunnelRow, byte[]> keyExtractor(SeaTunnelRowType rowType) {
        return row -> (byte[]) row.getField(rowType.indexOf(KEY));
    }

    private static Function<SeaTunnelRow, byte[]> valueExtractor(
            SeaTunnelRowType rowType,
            MessageFormat format,
            String delimiter,
            ReadonlyConfig pluginConfig) {
        SerializationSchema serializationSchema =
                createSerializationSchema(rowType, format, delimiter, false, pluginConfig);
        return row -> serializationSchema.serialize(row);
    }

    private static Function<SeaTunnelRow, byte[]> valueExtractor(
            List<String> headerFields,
            List<String> messageValueFields,
            SeaTunnelRowType rowType,
            MessageFormat format,
            String delimiter,
            ReadonlyConfig pluginConfig) {
        if ((headerFields == null || headerFields.isEmpty())
                && (messageValueFields == null || messageValueFields.isEmpty())) {
            return valueExtractor(rowType, format, delimiter, pluginConfig);
        }

        // Create a new row type excluding header fields or retaining only message value fields
        SeaTunnelRowType valueRowType =
                createValueRowType(headerFields, messageValueFields, rowType);
        Function<SeaTunnelRow, SeaTunnelRow> valueRowExtractor =
                createValueRowExtractor(valueRowType, rowType);
        SerializationSchema serializationSchema =
                createSerializationSchema(valueRowType, format, delimiter, false, pluginConfig);
        return row -> serializationSchema.serialize(valueRowExtractor.apply(row));
    }

    private static Function<SeaTunnelRow, byte[]> valueExtractor(SeaTunnelRowType rowType) {
        return row -> (byte[]) row.getField(rowType.indexOf(VALUE));
    }

    private static SeaTunnelRowType createKeyType(
            List<String> keyFieldNames, SeaTunnelRowType rowType) {
        int[] keyFieldIndexArr = new int[keyFieldNames.size()];
        SeaTunnelDataType[] keyFieldDataTypeArr = new SeaTunnelDataType[keyFieldNames.size()];
        for (int i = 0; i < keyFieldNames.size(); i++) {
            String keyFieldName = keyFieldNames.get(i);
            int rowFieldIndex = rowType.indexOf(keyFieldName);
            keyFieldIndexArr[i] = rowFieldIndex;
            keyFieldDataTypeArr[i] = rowType.getFieldType(rowFieldIndex);
        }
        return new SeaTunnelRowType(keyFieldNames.toArray(new String[0]), keyFieldDataTypeArr);
    }

    private static SeaTunnelRowType createValueRowType(
            List<String> headerFieldNames,
            List<String> messageValueFields,
            SeaTunnelRowType rowType) {
        List<String> valueFieldNames = new java.util.ArrayList<>();
        List<SeaTunnelDataType> valueFieldTypes = new java.util.ArrayList<>();

        if (messageValueFields != null && !messageValueFields.isEmpty()) {
            for (String fieldName : messageValueFields) {
                valueFieldNames.add(fieldName);
                valueFieldTypes.add(rowType.getFieldType(rowType.indexOf(fieldName)));
            }
        } else {
            for (int i = 0; i < rowType.getTotalFields(); i++) {
                String fieldName = rowType.getFieldName(i);
                if (headerFieldNames == null || !headerFieldNames.contains(fieldName)) {
                    valueFieldNames.add(fieldName);
                    valueFieldTypes.add(rowType.getFieldType(i));
                }
            }
        }

        return new SeaTunnelRowType(
                valueFieldNames.toArray(new String[0]),
                valueFieldTypes.toArray(new SeaTunnelDataType[0]));
    }

    private static Function<SeaTunnelRow, SeaTunnelRow> createKeyRowExtractor(
            SeaTunnelRowType keyType, SeaTunnelRowType rowType) {
        int[] keyIndex = new int[keyType.getTotalFields()];
        for (int i = 0; i < keyType.getTotalFields(); i++) {
            keyIndex[i] = rowType.indexOf(keyType.getFieldName(i));
        }
        return row -> {
            Object[] fields = new Object[keyType.getTotalFields()];
            for (int i = 0; i < keyIndex.length; i++) {
                fields[i] = row.getField(keyIndex[i]);
            }

            SeaTunnelRow newKeyRow = new SeaTunnelRow(fields);
            newKeyRow.setRowKind(row.getRowKind());
            newKeyRow.setTableId(row.getTableId());
            return newKeyRow;
        };
    }

    private static Function<SeaTunnelRow, SeaTunnelRow> createValueRowExtractor(
            SeaTunnelRowType valueType, SeaTunnelRowType rowType) {
        int[] valueIndex = new int[valueType.getTotalFields()];
        for (int i = 0; i < valueType.getTotalFields(); i++) {
            valueIndex[i] = rowType.indexOf(valueType.getFieldName(i));
        }
        return row -> {
            Object[] fields = new Object[valueType.getTotalFields()];
            for (int i = 0; i < valueIndex.length; i++) {
                fields[i] = row.getField(valueIndex[i]);
            }

            SeaTunnelRow newRow = new SeaTunnelRow(fields);
            newRow.setRowKind(row.getRowKind());
            newRow.setTableId(row.getTableId());

            return newRow;
        };
    }

    /** Check the projected fields before a producer opens, even for null or empty maps. */
    private static void validateAvroMapKeys(SeaTunnelDataType<?> type, String path) {
        switch (type.getSqlType()) {
            case ROW:
                SeaTunnelRowType row = (SeaTunnelRowType) type;
                for (int i = 0; i < row.getTotalFields(); i++) {
                    String name = row.getFieldName(i);
                    validateAvroMapKeys(
                            row.getFieldType(i), path.isEmpty() ? name : path + "." + name);
                }
                break;
            case ARRAY:
                validateAvroMapKeys(((ArrayType<?, ?>) type).getElementType(), path);
                break;
            case MAP:
                MapType<?, ?> map = (MapType<?, ?>) type;
                if (map.getKeyType().getSqlType() == SqlType.TIMESTAMP_TZ) {
                    throw new SeaTunnelAvroFormatException(
                            AvroFormatErrorCode.UNSUPPORTED_DATA_TYPE,
                            "Avro map field '" + path + "' cannot use TIMESTAMP_TZ keys");
                }
                validateAvroMapKeys(map.getValueType(), path);
                break;
            default:
                break;
        }
    }

    private static SerializationSchema createSerializationSchema(
            SeaTunnelRowType rowType,
            MessageFormat format,
            String delimiter,
            boolean isKey,
            ReadonlyConfig pluginConfig) {
        switch (format) {
            case JSON:
            case NATIVE:
                return new JsonSerializationSchema(rowType);
            case TEXT:
                return TextSerializationSchema.builder()
                        .seaTunnelRowType(rowType)
                        .delimiter(delimiter)
                        .build();
            case CANAL_JSON:
                return new CanalJsonSerializationSchema(rowType);
            case OGG_JSON:
                return new OggJsonSerializationSchema(rowType);
            case DEBEZIUM_JSON:
                return new DebeziumJsonSerializationSchema(rowType);
            case MAXWELL_JSON:
                return new MaxWellJsonSerializationSchema(rowType);
            case COMPATIBLE_DEBEZIUM_JSON:
                return new CompatibleDebeziumJsonSerializationSchema(rowType, isKey);
            case AVRO:
                validateAvroMapKeys(rowType, "");
                // Opt-in: a null plugin config (legacy create() overloads) keeps the default
                // binary layout.
                boolean avroRowNullable =
                        pluginConfig != null
                                && pluginConfig.get(AvroFormatOptions.AVRO_ROW_NULLABLE);
                return new AvroSerializationSchema(rowType, avroRowNullable);
            case PROTOBUF:
                String protobufMessageName = pluginConfig.get(PROTOBUF_MESSAGE_NAME);
                String protobufSchema = pluginConfig.get(PROTOBUF_SCHEMA);
                return new ProtobufSerializationSchema(
                        rowType, protobufMessageName, protobufSchema);
            default:
                throw new SeaTunnelJsonFormatException(
                        CommonErrorCodeDeprecated.UNSUPPORTED_DATA_TYPE,
                        "Unsupported format: " + format);
        }
    }

    private static Iterable<Header> convertToKafkaHeaders(Map<String, String> headersMap) {
        if (MapUtils.isEmpty(headersMap)) {
            return null;
        }
        RecordHeaders kafkaHeaders = new RecordHeaders();
        for (Map.Entry<String, String> entry : headersMap.entrySet()) {
            kafkaHeaders.add(
                    new RecordHeader(
                            entry.getKey(), entry.getValue().getBytes(StandardCharsets.UTF_8)));
        }
        return kafkaHeaders;
    }
}
