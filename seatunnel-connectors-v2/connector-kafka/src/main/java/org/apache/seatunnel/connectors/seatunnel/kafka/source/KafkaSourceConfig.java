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

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.ConnectorCommonOptions;
import org.apache.seatunnel.api.options.table.TableIdentifierOptions;
import org.apache.seatunnel.api.options.table.TableSchemaOptions;
import org.apache.seatunnel.api.serialization.DeserializationSchema;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.MetadataColumn;
import org.apache.seatunnel.api.table.catalog.MetadataSchema;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.catalog.schema.ReadonlyConfigParser;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.common.utils.TemporaryClassLoaderContext;
import org.apache.seatunnel.connectors.seatunnel.kafka.KafkaClientUtils;
import org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.kafka.config.MessageFormat;
import org.apache.seatunnel.connectors.seatunnel.kafka.config.MessageFormatErrorHandleWay;
import org.apache.seatunnel.connectors.seatunnel.kafka.config.TableIdentifierConfig;
import org.apache.seatunnel.format.avro.AvroDeserializationSchema;
import org.apache.seatunnel.format.avro.AvroFormatOptions;
import org.apache.seatunnel.format.compatible.kafka.connect.json.CompatibleKafkaConnectDeserializationSchema;
import org.apache.seatunnel.format.compatible.kafka.connect.json.KafkaConnectJsonFormatOptions;
import org.apache.seatunnel.format.compatible.kafka.connect.json.NativeKafkaConnectDeserializationSchema;
import org.apache.seatunnel.format.json.JsonDeserializationSchema;
import org.apache.seatunnel.format.json.canal.CanalJsonDeserializationSchema;
import org.apache.seatunnel.format.json.debezium.DebeziumJsonDeserializationSchema;
import org.apache.seatunnel.format.json.debezium.DebeziumJsonDeserializationSchemaDispatcher;
import org.apache.seatunnel.format.json.exception.SeaTunnelJsonFormatException;
import org.apache.seatunnel.format.json.maxwell.MaxWellJsonDeserializationSchema;
import org.apache.seatunnel.format.json.ogg.OggJsonDeserializationSchema;
import org.apache.seatunnel.format.protobuf.ProtobufDeserializationSchema;
import org.apache.seatunnel.format.protobuf.SchemaRegistryAwareProtobufDeserializationSchema;
import org.apache.seatunnel.format.text.TextDeserializationSchema;
import org.apache.seatunnel.format.text.constant.TextFormatConstant;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaBaseConstants.HEADERS;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaBaseConstants.KEY;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaBaseConstants.OFFSET;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaBaseConstants.PARTITION;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaBaseConstants.TIMESTAMP;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaBaseConstants.TIMESTAMP_TYPE;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaBaseConstants.VALUE;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.AVRO_SCHEMA;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.BOOTSTRAP_SERVERS;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.COMMIT_ON_CHECKPOINT;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.CONSUMER_GROUP;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.DEBEZIUM_RECORD_INCLUDE_SCHEMA;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.DEBEZIUM_RECORD_TABLE_FILTER;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.FIELD_DELIMITER;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.FORMAT;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.IGNORE_NO_LEADER_PARTITION;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.KAFKA_CONFIG;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.KEY_PARTITION_DISCOVERY_INTERVAL_MILLIS;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.KEY_POLL_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.MESSAGE_FORMAT_ERROR_HANDLE_WAY_OPTION;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.PATTERN;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.PROTOBUF_MESSAGE_NAME;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.PROTOBUF_SCHEMA;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.READER_CACHE_QUEUE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.START_MODE;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.START_MODE_END_TIMESTAMP;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.START_MODE_OFFSETS;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.START_MODE_TIMESTAMP;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.STRIP_SCHEMA_REGISTRY_HEADER;
import static org.apache.seatunnel.connectors.seatunnel.kafka.config.KafkaSourceOptions.TOPIC;

@Slf4j
public class KafkaSourceConfig implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final long DEFAULT_PARALLELISM_INFER_TIMEOUT_MS = 30_000L;

    @Getter private final String bootstrap;
    @Getter private final Map<TablePath, ConsumerMetadata> mapMetadata;
    @Getter private final boolean commitOnCheckpoint;
    @Getter private final Properties properties;
    @Getter private final long discoveryIntervalMillis;
    @Getter private final MessageFormatErrorHandleWay messageFormatErrorHandleWay;
    @Getter private final String consumerGroup;
    @Getter private final long pollTimeout;
    @Getter private final int readerCacheQueueSize;
    @Getter private final boolean ignoreNoLeaderPartition;

    public KafkaSourceConfig(ReadonlyConfig readonlyConfig) {
        this.bootstrap = readonlyConfig.get(BOOTSTRAP_SERVERS);
        this.mapMetadata = createMapConsumerMetadata(readonlyConfig);
        this.commitOnCheckpoint = readonlyConfig.get(COMMIT_ON_CHECKPOINT);
        this.properties = createKafkaProperties(readonlyConfig);
        this.discoveryIntervalMillis = readonlyConfig.get(KEY_PARTITION_DISCOVERY_INTERVAL_MILLIS);
        this.messageFormatErrorHandleWay =
                readonlyConfig.get(MESSAGE_FORMAT_ERROR_HANDLE_WAY_OPTION);
        this.pollTimeout = readonlyConfig.get(KEY_POLL_TIMEOUT);
        this.consumerGroup = readonlyConfig.get(CONSUMER_GROUP);
        this.readerCacheQueueSize = readonlyConfig.get(READER_CACHE_QUEUE_SIZE);
        this.ignoreNoLeaderPartition = readonlyConfig.get(IGNORE_NO_LEADER_PARTITION);
    }

    private Properties createKafkaProperties(ReadonlyConfig readonlyConfig) {
        Properties resultProperties = new Properties();
        readonlyConfig.getOptional(KAFKA_CONFIG).ifPresent(resultProperties::putAll);
        return resultProperties;
    }

    private Map<TablePath, ConsumerMetadata> createMapConsumerMetadata(
            ReadonlyConfig readonlyConfig) {
        List<ConsumerMetadata> consumerMetadataList;
        if (readonlyConfig.getOptional(KafkaSourceOptions.TABLE_CONFIGS).isPresent()) {
            consumerMetadataList =
                    readonlyConfig.get(KafkaSourceOptions.TABLE_CONFIGS).stream()
                            .map(ReadonlyConfig::fromMap)
                            .map(this::createConsumerMetadata)
                            .collect(Collectors.toList());
        } else if (readonlyConfig.getOptional(KafkaSourceOptions.TABLE_LIST).isPresent()) {
            consumerMetadataList =
                    readonlyConfig.get(KafkaSourceOptions.TABLE_LIST).stream()
                            .map(ReadonlyConfig::fromMap)
                            .map(this::createConsumerMetadata)
                            .collect(Collectors.toList());
        } else {
            consumerMetadataList =
                    Collections.singletonList(createConsumerMetadata(readonlyConfig));
        }

        return consumerMetadataList.stream()
                .collect(
                        Collectors.toMap(
                                consumerMetadata ->
                                        getTablePathFromSchema(
                                                readonlyConfig, consumerMetadata.getTopic()),
                                consumerMetadata -> consumerMetadata));
    }

    private ConsumerMetadata createConsumerMetadata(ReadonlyConfig readonlyConfig) {
        ConsumerMetadata consumerMetadata = new ConsumerMetadata();
        consumerMetadata.setTopic(readonlyConfig.get(TOPIC));
        consumerMetadata.setPattern(readonlyConfig.get(PATTERN));
        consumerMetadata.setProperties(new Properties());

        CatalogTable baseCatalogTable = createCatalogTable(readonlyConfig);
        List<String> headerFields =
                readonlyConfig
                        .getOptional(KafkaSourceOptions.KAFKA_HEADERS_FIELDS)
                        .orElse(Collections.emptyList());
        MessageFormat format = readonlyConfig.get(FORMAT);

        boolean applyHeaderFields = !headerFields.isEmpty() && format != MessageFormat.NATIVE;

        DeserializationSchema<SeaTunnelRow> schema =
                createDeserializationSchema(baseCatalogTable, readonlyConfig, headerFields);

        CatalogTable outputCatalogTable =
                applyHeaderFields
                        ? extendCatalogTableWithHeaderFields(baseCatalogTable, headerFields)
                        : baseCatalogTable;

        if (!headerFields.isEmpty() && format == MessageFormat.COMPATIBLE_KAFKA_CONNECT_JSON) {
            consumerMetadata.setKafkaHeaderFields(headerFields);
        }

        consumerMetadata.setCatalogTable(outputCatalogTable);
        consumerMetadata.setDeserializationSchema(schema);

        // parse start mode
        readonlyConfig
                .getOptional(START_MODE)
                .ifPresent(
                        startMode -> {
                            consumerMetadata.setStartMode(startMode);
                            switch (startMode) {
                                case TIMESTAMP:
                                    long startOffsetsTimestamp =
                                            readonlyConfig.get(START_MODE_TIMESTAMP);
                                    long currentTimestamp = System.currentTimeMillis();
                                    // Runtime check: cannot be declarative (depends on current
                                    // time)
                                    if (startOffsetsTimestamp > currentTimestamp) {
                                        throw new IllegalArgumentException(
                                                "start_mode.timestamp must not be greater than the current time");
                                    }
                                    consumerMetadata.setStartOffsetsTimestamp(
                                            startOffsetsTimestamp);
                                    if (Objects.nonNull(
                                            readonlyConfig.get(START_MODE_END_TIMESTAMP))) {
                                        long endOffsetsTimestamp =
                                                readonlyConfig.get(START_MODE_END_TIMESTAMP);
                                        // Runtime check: cannot be declarative (depends on current
                                        // time)
                                        if (endOffsetsTimestamp > currentTimestamp) {
                                            throw new IllegalArgumentException(
                                                    "start_mode.end_timestamp must not be greater than the current time");
                                        }
                                        consumerMetadata.setEndOffsetsTimestamp(
                                                endOffsetsTimestamp);
                                    }
                                    break;
                                case SPECIFIC_OFFSETS:
                                    Map<String, Long> offsetMap =
                                            readonlyConfig.get(START_MODE_OFFSETS);
                                    Map<TopicPartition, Long> specificStartOffsets =
                                            new HashMap<>();
                                    offsetMap.forEach(
                                            (topicPartitionKey, offset) -> {
                                                int splitIndex = topicPartitionKey.lastIndexOf("-");
                                                String topic =
                                                        topicPartitionKey.substring(0, splitIndex);
                                                String partition =
                                                        topicPartitionKey.substring(splitIndex + 1);
                                                TopicPartition topicPartition =
                                                        new TopicPartition(
                                                                topic, Integer.parseInt(partition));
                                                specificStartOffsets.put(topicPartition, offset);
                                            });
                                    consumerMetadata.setSpecificStartOffsets(specificStartOffsets);
                                    break;
                                default:
                                    break;
                            }
                        });

        return consumerMetadata;
    }

    private CatalogTable createCatalogTable(ReadonlyConfig readonlyConfig) {
        Optional<Map<String, Object>> schemaOptions =
                readonlyConfig.getOptional(KafkaSourceOptions.SCHEMA);

        TableSchema tableSchema;
        MessageFormat format = readonlyConfig.get(FORMAT);

        if (format == MessageFormat.NATIVE) {
            tableSchema = nativeTableSchema();
        } else if (schemaOptions.isPresent()) {
            tableSchema = new ReadonlyConfigParser().parse(readonlyConfig);
        } else {
            tableSchema =
                    TableSchema.builder()
                            .column(
                                    PhysicalColumn.of(
                                            "content", BasicType.STRING_TYPE, 0, false, null, null))
                            .build();
        }
        TablePath tablePath = getTablePathFromSchema(readonlyConfig, readonlyConfig.get(TOPIC));

        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("", tablePath),
                        tableSchema,
                        new HashMap<String, String>() {
                            {
                                Optional.ofNullable(readonlyConfig.get(PROTOBUF_MESSAGE_NAME))
                                        .ifPresent(
                                                value -> put(PROTOBUF_MESSAGE_NAME.key(), value));

                                Optional.ofNullable(readonlyConfig.get(PROTOBUF_SCHEMA))
                                        .ifPresent(value -> put(PROTOBUF_SCHEMA.key(), value));
                            }
                        },
                        Collections.emptyList(),
                        null);

        // Expose Kafka record timestamp as metadata 'EventTime' for Metadata transform
        MetadataSchema metadataSchema =
                MetadataSchema.builder()
                        .column(
                                MetadataColumn.of(
                                        org.apache.seatunnel.api.table.type.CommonOptions.EVENT_TIME
                                                .getName(),
                                        BasicType.LONG_TYPE,
                                        0L,
                                        true,
                                        null,
                                        null))
                        .build();

        return CatalogTable.withMetadata(catalogTable, metadataSchema);
    }

    private TablePath getTablePathFromSchema(ReadonlyConfig readonlyConfig, String topicName) {
        ReadonlyConfig schema =
                readonlyConfig
                        .getOptional(TableSchemaOptions.SCHEMA)
                        .map(ReadonlyConfig::fromMap)
                        .orElse(ReadonlyConfig.fromMap(Collections.emptyMap()));

        return schema.getOptional(TableIdentifierOptions.TABLE)
                .map(KafkaSourceConfig::parseKafkaTablePath)
                .orElseGet(() -> TablePath.of(null, topicName));
    }

    private static TablePath parseKafkaTablePath(String tableName) {
        if (StringUtils.countMatches(tableName, ".") > 2) {
            return TablePath.of(null, tableName);
        }
        return TablePath.of(tableName);
    }

    private DeserializationSchema<SeaTunnelRow> createDeserializationSchema(
            CatalogTable catalogTable, ReadonlyConfig readonlyConfig, List<String> headerFields) {
        SeaTunnelRowType seaTunnelRowType = catalogTable.getSeaTunnelRowType();
        MessageFormat format = readonlyConfig.get(FORMAT);

        DeserializationSchema<SeaTunnelRow> schema;

        if (format == MessageFormat.NATIVE) {
            schema =
                    new NativeKafkaConnectDeserializationSchema(
                            catalogTable, false, false, false, false);
        } else if (!readonlyConfig.getOptional(ConnectorCommonOptions.SCHEMA).isPresent()) {
            schema =
                    TextDeserializationSchema.builder()
                            .seaTunnelRowType(seaTunnelRowType)
                            .delimiter(TextFormatConstant.PLACEHOLDER)
                            .setCatalogTable(catalogTable)
                            .build();
        } else {
            switch (format) {
                case JSON:
                    schema = new JsonDeserializationSchema(catalogTable, false, false);
                    break;
                case TEXT:
                    String delimiter = readonlyConfig.get(FIELD_DELIMITER);
                    schema =
                            TextDeserializationSchema.builder()
                                    .seaTunnelRowType(seaTunnelRowType)
                                    .delimiter(delimiter)
                                    .build();
                    break;
                case CANAL_JSON:
                    schema =
                            CanalJsonDeserializationSchema.builder(catalogTable)
                                    .setIgnoreParseErrors(true)
                                    .build();
                    break;
                case OGG_JSON:
                    schema =
                            OggJsonDeserializationSchema.builder(catalogTable)
                                    .setIgnoreParseErrors(true)
                                    .build();
                    break;
                case MAXWELL_JSON:
                    schema =
                            MaxWellJsonDeserializationSchema.builder(catalogTable)
                                    .setIgnoreParseErrors(true)
                                    .build();
                    break;
                case COMPATIBLE_KAFKA_CONNECT_JSON:
                    Boolean keySchemaEnable =
                            readonlyConfig.get(
                                    KafkaConnectJsonFormatOptions.KEY_CONVERTER_SCHEMA_ENABLED);
                    Boolean valueSchemaEnable =
                            readonlyConfig.get(
                                    KafkaConnectJsonFormatOptions.VALUE_CONVERTER_SCHEMA_ENABLED);
                    schema =
                            new CompatibleKafkaConnectDeserializationSchema(
                                    catalogTable, keySchemaEnable, valueSchemaEnable, false, false);
                    break;
                case DEBEZIUM_JSON:
                    boolean includeSchema = readonlyConfig.get(DEBEZIUM_RECORD_INCLUDE_SCHEMA);
                    TableIdentifierConfig tableFilter =
                            readonlyConfig.get(DEBEZIUM_RECORD_TABLE_FILTER);
                    if (tableFilter != null) {
                        TablePath tablePath =
                                TablePath.of(
                                        StringUtils.isNotEmpty(tableFilter.getDatabaseName())
                                                ? tableFilter.getDatabaseName()
                                                : null,
                                        StringUtils.isNotEmpty(tableFilter.getSchemaName())
                                                ? tableFilter.getSchemaName()
                                                : null,
                                        StringUtils.isNotEmpty(tableFilter.getTableName())
                                                ? tableFilter.getTableName()
                                                : null);
                        Map<TablePath, DebeziumJsonDeserializationSchema> tableDeserializationMap =
                                Collections.singletonMap(
                                        tablePath,
                                        new DebeziumJsonDeserializationSchema(
                                                catalogTable, true, includeSchema));
                        schema =
                                new DebeziumJsonDeserializationSchemaDispatcher(
                                        tableDeserializationMap, true, includeSchema);
                    } else {
                        schema =
                                new DebeziumJsonDeserializationSchema(
                                        catalogTable, true, includeSchema);
                    }
                    break;
                case AVRO:
                    Optional<String> avroSchema = readonlyConfig.getOptional(AVRO_SCHEMA);
                    boolean stripAvroSchemaRegistryHeader =
                            readonlyConfig.get(STRIP_SCHEMA_REGISTRY_HEADER);
                    if (stripAvroSchemaRegistryHeader && !avroSchema.isPresent()) {
                        throw new SeaTunnelJsonFormatException(
                                CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                                "avro_schema must be configured when strip_schema_registry_header is enabled for avro format");
                    }
                    // An explicit avro_schema describes the actual wire layout and stays
                    // authoritative; the nullable row flag only shapes the schema derived from
                    // the configured schema block when avro_schema is absent.
                    boolean avroRowNullable =
                            readonlyConfig.get(AvroFormatOptions.AVRO_ROW_NULLABLE);
                    schema =
                            new AvroDeserializationSchema(
                                    catalogTable,
                                    avroSchema.orElse(null),
                                    stripAvroSchemaRegistryHeader,
                                    avroRowNullable);
                    break;
                case PROTOBUF:
                    boolean stripSchemaRegistryHeader =
                            readonlyConfig.get(STRIP_SCHEMA_REGISTRY_HEADER);
                    if (stripSchemaRegistryHeader) {
                        schema = new SchemaRegistryAwareProtobufDeserializationSchema(catalogTable);
                    } else {
                        schema = new ProtobufDeserializationSchema(catalogTable);
                    }
                    break;
                default:
                    throw new SeaTunnelJsonFormatException(
                            CommonErrorCodeDeprecated.UNSUPPORTED_DATA_TYPE,
                            "Unsupported format: " + format);
            }
        }

        if (schema instanceof NativeKafkaConnectDeserializationSchema
                || schema instanceof CompatibleKafkaConnectDeserializationSchema) {
            return schema;
        }

        if (!headerFields.isEmpty() && format != MessageFormat.NATIVE) {
            SeaTunnelRowType baseRowType = (SeaTunnelRowType) schema.getProducedType();
            SeaTunnelRowType extendedRowType = buildExtendedRowType(baseRowType, headerFields);
            schema = new KafkaHeadersDeserializationSchema(schema, headerFields, extendedRowType);
        }

        return new KafkaEventTimeDeserializationSchema(schema);
    }

    private SeaTunnelRowType buildExtendedRowType(
            SeaTunnelRowType baseRowType, List<String> headerFieldNames) {
        int baseCount = baseRowType.getTotalFields();
        String[] fieldNames = new String[baseCount + headerFieldNames.size()];
        SeaTunnelDataType<?>[] fieldTypes =
                new SeaTunnelDataType[baseCount + headerFieldNames.size()];

        System.arraycopy(baseRowType.getFieldNames(), 0, fieldNames, 0, baseCount);
        System.arraycopy(baseRowType.getFieldTypes(), 0, fieldTypes, 0, baseCount);

        for (int i = 0; i < headerFieldNames.size(); i++) {
            fieldNames[baseCount + i] = headerFieldNames.get(i);
            fieldTypes[baseCount + i] = BasicType.STRING_TYPE;
        }

        return new SeaTunnelRowType(fieldNames, fieldTypes);
    }

    private CatalogTable extendCatalogTableWithHeaderFields(
            CatalogTable catalogTable, List<String> headerFieldNames) {
        TableSchema baseSchema = catalogTable.getTableSchema();
        TableSchema.Builder builder =
                TableSchema.builder()
                        .columns(baseSchema.getColumns())
                        .primaryKey(baseSchema.getPrimaryKey())
                        .constraintKey(baseSchema.getConstraintKeys());

        for (String headerField : headerFieldNames) {
            builder.column(
                    PhysicalColumn.of(headerField, BasicType.STRING_TYPE, 0, true, null, null));
        }

        return CatalogTable.of(
                catalogTable.getTableId(),
                builder.build(),
                catalogTable.getOptions(),
                catalogTable.getPartitionKeys(),
                catalogTable.getComment(),
                catalogTable.getCatalogName(),
                catalogTable.getMetadataSchema());
    }

    private TableSchema nativeTableSchema() {
        return TableSchema.builder()
                .column(
                        PhysicalColumn.of(
                                HEADERS,
                                new MapType<>(BasicType.STRING_TYPE, BasicType.STRING_TYPE),
                                0,
                                false,
                                null,
                                null))
                .column(
                        PhysicalColumn.of(
                                KEY, PrimitiveByteArrayType.INSTANCE, 0, false, null, null))
                .column(PhysicalColumn.of(OFFSET, BasicType.LONG_TYPE, 0, false, null, null))
                .column(PhysicalColumn.of(PARTITION, BasicType.INT_TYPE, 0, false, null, null))
                .column(PhysicalColumn.of(TIMESTAMP, BasicType.LONG_TYPE, 0, false, null, null))
                .column(
                        PhysicalColumn.of(
                                TIMESTAMP_TYPE, BasicType.STRING_TYPE, 0, false, null, null))
                .column(
                        PhysicalColumn.of(
                                VALUE, PrimitiveByteArrayType.INSTANCE, 0, false, null, null))
                .build();
    }

    /**
     * Queries Kafka topic metadata to sum the number of readable partitions across all configured
     * topics.
     *
     * @return total partition count, or {@code 1} when metadata cannot be resolved
     */
    public int getTotalPartitionCount() {
        Properties props = new Properties();
        props.putAll(this.properties);
        props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, this.bootstrap);
        if (!props.containsKey(ConsumerConfig.CLIENT_ID_CONFIG)) {
            props.setProperty(
                    ConsumerConfig.CLIENT_ID_CONFIG,
                    "seatunnel-parallelism-infer-" + UUID.randomUUID());
        }
        long timeoutMs = resolveInferTimeoutMs(props);
        try (TemporaryClassLoaderContext ignored =
                        TemporaryClassLoaderContext.of(KafkaClientUtils.class.getClassLoader());
                AdminClient adminClient = AdminClient.create(props)) {
            return getTotalPartitionCount(adminClient, timeoutMs);
        } catch (CancellationException e) {
            throw e;
        } catch (Exception e) {
            log.warn("Failed to infer parallelism from Kafka partitions, falling back to 1", e);
            return 1;
        }
    }

    @VisibleForTesting
    public int getTotalPartitionCount(AdminClient adminClient) {
        return getTotalPartitionCount(adminClient, resolveInferTimeoutMs(this.properties));
    }

    @VisibleForTesting
    int getTotalPartitionCount(AdminClient adminClient, long timeoutMs) {
        try {
            Set<String> topics = new LinkedHashSet<>();
            Set<String> availableTopics = null;
            for (ConsumerMetadata metadata : mapMetadata.values()) {
                if (StringUtils.isBlank(metadata.getTopic())) {
                    continue;
                }
                if (metadata.isPattern()) {
                    if (availableTopics == null) {
                        availableTopics =
                                adminClient
                                        .listTopics()
                                        .names()
                                        .get(timeoutMs, TimeUnit.MILLISECONDS);
                    }
                    Pattern pattern = Pattern.compile(metadata.getTopic());
                    availableTopics.stream()
                            .filter(topic -> pattern.matcher(topic).matches())
                            .forEach(topics::add);
                } else {
                    Arrays.stream(metadata.getTopic().split(","))
                            .map(String::trim)
                            .filter(StringUtils::isNotEmpty)
                            .forEach(topics::add);
                }
            }

            if (topics.isEmpty()) {
                log.warn("No topics found for Kafka parallelism inference, falling back to 1");
                return 1;
            }

            Map<String, TopicDescription> descriptions =
                    adminClient
                            .describeTopics(topics)
                            .allTopicNames()
                            .get(timeoutMs, TimeUnit.MILLISECONDS);
            int totalPartitions =
                    descriptions.values().stream()
                            .filter(Objects::nonNull)
                            .mapToInt(
                                    desc ->
                                            (int)
                                                    desc.partitions().stream()
                                                            .filter(
                                                                    partitionInfo ->
                                                                            !this
                                                                                            .ignoreNoLeaderPartition
                                                                                    || partitionInfo
                                                                                                    .leader()
                                                                                            != null)
                                                            .count())
                            .sum();

            log.info(
                    "Inferred parallelism from Kafka partitions: {} (topics: {})",
                    totalPartitions,
                    topics);
            return totalPartitions > 0 ? totalPartitions : 1;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            CancellationException cancelled =
                    new CancellationException(
                            "Interrupted while inferring parallelism from Kafka partitions");
            cancelled.initCause(e);
            throw cancelled;
        } catch (CancellationException e) {
            throw e;
        } catch (Exception e) {
            log.warn("Failed to infer parallelism from Kafka partitions, falling back to 1", e);
            return 1;
        }
    }

    private static long resolveInferTimeoutMs(Properties props) {
        for (String key :
                Arrays.asList(
                        AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG,
                        AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG)) {
            Object raw = props.get(key);
            if (raw != null) {
                try {
                    long parsed = Long.parseLong(raw.toString().trim());
                    if (parsed > 0) {
                        return parsed;
                    }
                } catch (NumberFormatException ignored) {
                    // ignore invalid override and fall back to default timeout
                }
            }
        }
        return DEFAULT_PARALLELISM_INFER_TIMEOUT_MS;
    }
}
