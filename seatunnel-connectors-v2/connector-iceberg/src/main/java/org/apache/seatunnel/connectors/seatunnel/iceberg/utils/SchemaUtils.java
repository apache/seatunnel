/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.iceberg.utils;

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.catalog.exception.CatalogException;
import org.apache.seatunnel.api.table.catalog.exception.DatabaseNotExistException;
import org.apache.seatunnel.api.table.catalog.exception.TableAlreadyExistException;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.connectors.seatunnel.iceberg.catalog.IcebergCatalog;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.iceberg.data.IcebergTypeMapper;
import org.apache.seatunnel.connectors.seatunnel.iceberg.exception.IcebergConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.iceberg.exception.IcebergConnectorException;
import org.apache.seatunnel.connectors.seatunnel.iceberg.sink.schema.SchemaAddColumn;
import org.apache.seatunnel.connectors.seatunnel.iceberg.sink.schema.SchemaChangeColumn;
import org.apache.seatunnel.connectors.seatunnel.iceberg.sink.schema.SchemaChangeWrapper;
import org.apache.seatunnel.connectors.seatunnel.iceberg.sink.schema.SchemaDeleteColumn;
import org.apache.seatunnel.connectors.seatunnel.iceberg.sink.schema.SchemaModifyColumn;

import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.Pair;
import org.apache.iceberg.util.Tasks;

import org.jetbrains.annotations.NotNull;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static java.util.stream.Collectors.toList;

@Slf4j
public class SchemaUtils {
    private static final Pattern TRANSFORM_REGEX = Pattern.compile("(\\w+)\\((.+)\\)");

    private static final int MIN_FORMAT_VERSION = 1;
    /** Highest table format version whose spec is finalized in the bundled Iceberg release. */
    private static final int MAX_FORMAT_VERSION = 3;

    private static final List<Types.NestedField> ROW_LINEAGE_COLUMNS =
            List.of(MetadataColumns.ROW_ID, MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER);

    private SchemaUtils() {}

    public static boolean requestsRowLineage(Schema schema, List<String> selectedColumns) {
        return ROW_LINEAGE_COLUMNS.stream()
                .anyMatch(
                        field ->
                                selectedColumns.contains(field.name())
                                        && schema.findField(field.name()) == null);
    }

    /**
     * Extends the table schema only for explicitly requested lineage columns. Default and wildcard
     * queries still see only data columns. The reserved columns require a v3 table, and the source
     * reader separately checks the data file format.
     */
    public static Schema includeRequestedRowLineage(Table table, List<String> selectedColumns) {
        Schema schema = table.schema();
        if (selectedColumns == null || selectedColumns.isEmpty()) {
            return schema;
        }

        List<Types.NestedField> metadata =
                ROW_LINEAGE_COLUMNS.stream()
                        .filter(field -> selectedColumns.contains(field.name()))
                        .filter(field -> schema.findField(field.name()) == null)
                        .collect(toList());
        if (metadata.isEmpty()) {
            return schema;
        }

        int formatVersion = TableUtil.formatVersion(table);
        if (formatVersion != 3) {
            throw new IcebergConnectorException(
                    IcebergConnectorErrorCode.UNSUPPORTED_TABLE_FORMAT_VERSION,
                    String.format(
                            "Row lineage projection requires Iceberg format version 3: table %s uses version %d",
                            table.name(), formatVersion));
        }
        return TypeUtil.join(schema, new Schema(metadata));
    }

    /**
     * Determines whether a reader projects lineage by Iceberg's reserved field IDs rather than by
     * names that could be supplied in an ordinary schema.
     */
    public static boolean projectsRowLineage(Schema schema) {
        return schema.findField(MetadataColumns.ROW_ID.fieldId()) != null
                || schema.findField(MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.fieldId()) != null;
    }

    public static Type.PrimitiveType needsDataTypeUpdate(Type currentIcebergType, Type afterType) {
        if (currentIcebergType.typeId() == Type.TypeID.FLOAT
                && afterType.typeId() == Type.TypeID.DOUBLE) {
            return Types.DoubleType.get();
        }
        if (currentIcebergType.typeId() == Type.TypeID.INTEGER
                && afterType.typeId() == Type.TypeID.LONG) {
            return Types.LongType.get();
        }
        return null;
    }

    public static void applySchemaUpdates(Table table, SchemaChangeWrapper wrapper) {
        if (wrapper == null || wrapper.empty()) {
            // no updates to apply
            return;
        }
        Tasks.range(1)
                .retry(IcebergSinkConfig.SCHEMA_UPDATE_RETRIES)
                .run(notUsed -> commitSchemaUpdates(table, wrapper));
    }

    public static Table autoCreateTable(
            Catalog catalog, TablePath tablePath, CatalogTable table, ReadonlyConfig readonlyConfig)
            throws TableAlreadyExistException, DatabaseNotExistException, CatalogException {
        TableSchema tableSchema = table.getTableSchema();
        // Resolve primary keys: explicit config takes precedence; fall back to the CatalogTable's
        // own PK for this catalog-creation path. This fallback is intentionally absent from the
        // CDC sink path (toIcebergSchema(tableSchema, readonlyConfig)) where inheriting the source
        // table PK would silently activate equality-delete semantics (apache/seatunnel#10747).
        List<String> pkColumns =
                readonlyConfig
                        .getOptional(IcebergSinkOptions.TABLE_PRIMARY_KEYS)
                        .map(e -> IcebergSinkConfig.stringToList(e, ","))
                        .orElseGet(
                                () ->
                                        Optional.ofNullable(tableSchema.getPrimaryKey())
                                                .map(PrimaryKey::getColumnNames)
                                                .orElse(Collections.emptyList()));
        // Convert sink config
        IcebergSinkConfig config = new IcebergSinkConfig(readonlyConfig);
        // build auto create table
        Map<String, String> options = new HashMap<>(table.getOptions());
        Optional.ofNullable(table.getComment())
                .map(e -> options.put(IcebergCatalog.PROPS_TABLE_COMMENT, e));
        // override
        options.putAll(config.getAutoCreateProps());
        TableIdentifier tableIdentifier = toIcebergTableIdentifier(tablePath);
        int formatVersion = requestedFormatVersion(tableIdentifier, options);
        Schema schema = toIcebergSchema(tableSchema, pkColumns, formatVersion);
        return createTable(catalog, tableIdentifier, config, schema, options);
    }

    public static Table autoCreateTable(
            Catalog catalog,
            TableIdentifier tableIdentifier,
            IcebergSinkConfig config,
            TableSchema tableSchema) {
        int formatVersion = requestedFormatVersion(tableIdentifier, config.getAutoCreateProps());
        // Generate struct type
        Schema schema = toIcebergSchema(tableSchema, config.getReadonlyConfig(), formatVersion);
        return createTable(catalog, tableIdentifier, config, schema, config.getAutoCreateProps());
    }

    /**
     * Returns the format version a table created with the given properties gets, failing fast for
     * values this connector does not support. Iceberg itself also accepts format version 4, whose
     * spec is still in development.
     */
    @VisibleForTesting
    static int requestedFormatVersion(
            TableIdentifier tableIdentifier, Map<String, String> tableProperties) {
        String value = tableProperties.get(TableProperties.FORMAT_VERSION);
        if (value == null) {
            return IcebergTypeMapper.DEFAULT_FORMAT_VERSION;
        }
        int formatVersion;
        try {
            // no trim: Iceberg parses the property as is
            formatVersion = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            formatVersion = -1;
        }
        if (formatVersion < MIN_FORMAT_VERSION || formatVersion > MAX_FORMAT_VERSION) {
            throw new IcebergConnectorException(
                    IcebergConnectorErrorCode.UNSUPPORTED_TABLE_FORMAT_VERSION,
                    String.format(
                            "Unsupported Iceberg table format-version '%s' for table %s, set in %s:"
                                    + " supported versions are %d to %d",
                            value,
                            tableIdentifier,
                            IcebergSinkOptions.AUTO_CREATE_PROPS.key(),
                            MIN_FORMAT_VERSION,
                            MAX_FORMAT_VERSION));
        }
        return formatVersion;
    }

    private static Table createTable(
            Catalog catalog,
            TableIdentifier tableIdentifier,
            IcebergSinkConfig config,
            Schema schema,
            Map<String, String> autoCreateProps) {

        List<String> partitionBy = config.getPartitionKeys();
        PartitionSpec spec;
        try {
            spec = SchemaUtils.createPartitionSpec(schema, partitionBy);
        } catch (Exception e) {
            log.error(
                    "Unable to create partition spec {}, table {} will be unpartitioned",
                    partitionBy,
                    tableIdentifier,
                    e);
            spec = PartitionSpec.unpartitioned();
        }
        PartitionSpec partitionSpec = spec;
        AtomicReference<Table> result = new AtomicReference<>();
        Tasks.range(1)
                .retry(IcebergSinkConfig.CREATE_TABLE_RETRIES)
                .run(
                        notUsed -> {
                            Table table =
                                    catalog.createTable(
                                            tableIdentifier,
                                            schema,
                                            partitionSpec,
                                            autoCreateProps);
                            result.set(table);
                        });
        return result.get();
    }

    /**
     * Converts a {@link TableSchema} to an Iceberg {@link Schema} for the CDC sink path.
     *
     * <p>Identifier fields are set ONLY when {@code iceberg.table.primary-keys} is explicitly
     * configured. The source table's primary key is intentionally NOT inherited: silently using the
     * MySQL PK activates {@code BaseEqualityDeltaWriter}, which emits positional deletes for
     * repeated keys within the same checkpoint window, causing silent data loss in append-only CDC
     * pipelines (apache/seatunnel#10747).
     *
     * <p>For explicit catalog table creation where the CatalogTable's own PK should be respected,
     * use {@link #autoCreateTable(Catalog, TablePath, CatalogTable, ReadonlyConfig)} which applies
     * the CatalogTable PK as a fallback.
     */
    @VisibleForTesting
    @NotNull protected static Schema toIcebergSchema(
            TableSchema tableSchema, ReadonlyConfig readonlyConfig) {
        return toIcebergSchema(
                tableSchema, readonlyConfig, IcebergTypeMapper.DEFAULT_FORMAT_VERSION);
    }

    @VisibleForTesting
    static Schema toIcebergSchema(
            TableSchema tableSchema, ReadonlyConfig readonlyConfig, int formatVersion) {
        List<String> pkColumns =
                readonlyConfig
                        .getOptional(IcebergSinkOptions.TABLE_PRIMARY_KEYS)
                        .map(e -> IcebergSinkConfig.stringToList(e, ","))
                        .orElse(Collections.emptyList());
        return toIcebergSchema(tableSchema, pkColumns, formatVersion);
    }

    @VisibleForTesting
    static Schema toIcebergSchema(TableSchema tableSchema, List<String> primaryKeyColumns) {
        return toIcebergSchema(
                tableSchema, primaryKeyColumns, IcebergTypeMapper.DEFAULT_FORMAT_VERSION);
    }

    @VisibleForTesting
    static Schema toIcebergSchema(
            TableSchema tableSchema, List<String> primaryKeyColumns, int formatVersion) {
        Types.StructType structType = SchemaUtils.toIcebergType(tableSchema, formatVersion);
        Set<Integer> identifierFieldIds =
                primaryKeyColumns.stream()
                        .map(f -> structType.field(f).fieldId())
                        .collect(Collectors.toSet());
        List<Types.NestedField> fields = new ArrayList<>();
        structType
                .fields()
                .forEach(
                        field ->
                                fields.add(
                                        identifierFieldIds.contains(field.fieldId())
                                                ? field.asRequired()
                                                : field.asOptional()));
        return new Schema(fields, identifierFieldIds);
    }

    public static TableIdentifier toIcebergTableIdentifier(TablePath tablePath) {
        return TableIdentifier.of(tablePath.getDatabaseName(), tablePath.getTableName());
    }

    public static TablePath toTablePath(TableIdentifier tableIdentifier) {
        return TablePath.of(tableIdentifier.namespace().toString(), tableIdentifier.name());
    }

    /** Commit table schema updates */
    private static void commitSchemaUpdates(Table table, SchemaChangeWrapper wrapper) {
        // get the latest schema in case another process updated it
        table.refresh();
        // filter out columns that have already been added
        List<SchemaAddColumn> addColumns =
                wrapper.addColumns().stream()
                        .filter(addCol -> !columnExists(table.schema(), addCol))
                        .collect(toList());

        // filter out columns that have the updated type
        List<SchemaModifyColumn> modifyColumns =
                wrapper.modifyColumns().stream()
                        .filter(updateType -> !typeMatches(table.schema(), updateType))
                        .collect(toList());

        // filter out columns that have already been deleted
        List<SchemaDeleteColumn> deleteColumns =
                wrapper.deleteColumns().stream()
                        .filter(deleteColumn -> findColumns(table.schema(), deleteColumn))
                        .collect(toList());

        // filter out columns that have already been changed
        List<SchemaChangeColumn> changeColumns =
                wrapper.changeColumns().stream()
                        .filter(changeColumn -> findColumns(table.schema(), changeColumn))
                        .collect(toList());

        if (addColumns.isEmpty()
                && modifyColumns.isEmpty()
                && deleteColumns.isEmpty()
                && changeColumns.isEmpty()) {
            // no updates to apply
            log.info("Schema for table {} already up-to-date", table.name());
            return;
        }

        // apply the updates
        UpdateSchema updateSchema = table.updateSchema();
        addColumns.forEach(
                update ->
                        updateSchema.addColumn(update.parentName(), update.name(), update.type()));
        modifyColumns.forEach(update -> updateSchema.updateColumn(update.name(), update.type()));
        deleteColumns.forEach(delete -> updateSchema.deleteColumn(delete.name()));
        changeColumns.forEach(
                changeColumn ->
                        updateSchema.renameColumn(changeColumn.oldName(), changeColumn.newName()));
        updateSchema.commit();
        log.info("Schema for table {} updated with new columns", table.name());
    }

    private static boolean columnExists(Schema schema, SchemaAddColumn update) {
        Types.StructType struct =
                update.parentName() == null
                        ? schema.asStruct()
                        : schema.findType(update.parentName()).asStructType();
        return struct.field(update.name()) != null;
    }

    private static boolean typeMatches(Schema schema, SchemaModifyColumn update) {
        Type currentType = schema.findType(update.name());
        if (currentType.typeId() == Type.TypeID.TIMESTAMP_NANO
                && update.type().typeId() == Type.TypeID.TIMESTAMP) {
            // SeaTunnel types carry no precision: keep a nanosecond column instead of trying to
            // narrow it to microseconds, which Iceberg rejects
            return ((Types.TimestampNanoType) currentType).shouldAdjustToUTC()
                    == ((Types.TimestampType) update.type()).shouldAdjustToUTC();
        }
        return currentType.typeId() == update.type().typeId();
    }

    private static boolean findColumns(Schema schema, SchemaDeleteColumn deleteColumn) {
        return schema.findField(deleteColumn.name()) != null;
    }

    private static boolean findColumns(
            org.apache.iceberg.Schema schema, SchemaChangeColumn changeColumn) {
        return schema.findField(changeColumn.oldName()) != null;
    }

    public static SeaTunnelDataType<?> toSeaTunnelType(String fieldName, Type type) {
        return IcebergTypeMapper.mapping(fieldName, type);
    }

    public static Type toIcebergType(SeaTunnelDataType<?> rowType) {
        return IcebergTypeMapper.toIcebergType(rowType);
    }

    public static Types.StructType toIcebergType(TableSchema tableSchema) {
        return toIcebergType(tableSchema, IcebergTypeMapper.DEFAULT_FORMAT_VERSION);
    }

    public static Types.StructType toIcebergType(TableSchema tableSchema, int formatVersion) {
        List<Types.NestedField> structFields = new ArrayList<>();
        AtomicInteger idIncrementer = new AtomicInteger(1);
        for (Column column : tableSchema.getColumns()) {
            Types.NestedField icebergField =
                    Types.NestedField.of(
                            idIncrementer.getAndIncrement(),
                            column.isNullable(),
                            column.getName(),
                            IcebergTypeMapper.toIcebergType(column, idIncrementer, formatVersion),
                            column.getComment());
            structFields.add(icebergField);
        }
        return Types.StructType.of(structFields);
    }

    public static PartitionSpec createPartitionSpec(Schema schema, List<String> partitionBy) {
        if (partitionBy.isEmpty()) {
            return PartitionSpec.unpartitioned();
        }
        PartitionSpec.Builder specBuilder = PartitionSpec.builderFor(schema);
        partitionBy.forEach(
                partitionField -> {
                    Matcher matcher = TRANSFORM_REGEX.matcher(partitionField);
                    if (matcher.matches()) {
                        String transform = matcher.group(1);
                        switch (transform) {
                            case "year":
                            case "years":
                                specBuilder.year(matcher.group(2));
                                break;
                            case "month":
                            case "months":
                                specBuilder.month(matcher.group(2));
                                break;
                            case "day":
                            case "days":
                                specBuilder.day(matcher.group(2));
                                break;
                            case "hour":
                            case "hours":
                                specBuilder.hour(matcher.group(2));
                                break;
                            case "bucket":
                                {
                                    Pair<String, Integer> args = transformArgPair(matcher.group(2));
                                    specBuilder.bucket(args.first(), args.second());
                                    break;
                                }
                            case "truncate":
                                {
                                    Pair<String, Integer> args = transformArgPair(matcher.group(2));
                                    specBuilder.truncate(args.first(), args.second());
                                    break;
                                }
                            default:
                                throw new UnsupportedOperationException(
                                        "Unsupported transform: " + transform);
                        }
                    } else {
                        specBuilder.identity(partitionField);
                    }
                });
        return specBuilder.build();
    }

    private static Pair<String, Integer> transformArgPair(String argsStr) {
        String[] parts = argsStr.split(",");
        if (parts.length != 2) {
            throw new IllegalArgumentException(
                    "Invalid argument " + argsStr + ", should have 2 parts");
        }
        return Pair.of(parts[0].trim(), Integer.parseInt(parts[1].trim()));
    }
}
