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

package org.apache.seatunnel.connectors.seatunnel.file.sink.writer;

import org.apache.seatunnel.shade.com.google.common.collect.Lists;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableChangeColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnsEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableDropColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableModifyColumnEvent;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.schema.handler.AlterTableSchemaEventHandler;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.Constants;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.common.utils.VariablesSubstitute;
import org.apache.seatunnel.connectors.seatunnel.file.config.CompressFormat;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileBaseSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileFormat;
import org.apache.seatunnel.connectors.seatunnel.file.config.HadoopConf;
import org.apache.seatunnel.connectors.seatunnel.file.exception.FileConnectorException;
import org.apache.seatunnel.connectors.seatunnel.file.hadoop.HadoopFileSystemProxy;
import org.apache.seatunnel.connectors.seatunnel.file.sink.commit.FileCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.file.sink.config.FileSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.file.sink.state.FileSinkState;

import org.apache.commons.collections4.CollectionUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import lombok.NonNull;
import lombok.SneakyThrows;

import java.io.File;
import java.io.IOException;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.stream.Collectors;

/**
 * Concurrency contract: {@code write}/{@code finishAndCloseFile} (declared per-format in
 * subclasses) and {@code prepareCommit}/{@code snapshotState}/{@code applySchemaChange}/{@code
 * abortPrepare} (here in the base class) all synchronize on the strategy instance monitor so that a
 * checkpoint can never close, snapshot, or delete a transaction's files while a row write is still
 * in flight (see #10523). Java does not require an override to keep a superclass method's {@code
 * synchronized} modifier, so every subclass that overrides one of these methods MUST also declare
 * it {@code synchronized}, or it silently drops out of this lock and reopens the race.
 */
public abstract class AbstractWriteStrategy<T> implements WriteStrategy<T> {
    protected final Logger log = LoggerFactory.getLogger(this.getClass());
    protected final FileSinkConfig fileSinkConfig;
    protected final CompressFormat compressFormat;
    // Non-final: rebuilt on each applySchemaChange call. Defensive copy in constructor.
    protected List<Integer> sinkColumnsIndexInRow;
    // Derived from sinkColumnsIndexInRow and rebuilt whenever that mapping is rebuilt, so the
    // per-record projection does not re-derive it for every row. Transient because it is a pure
    // cache: it is rebuilt on first use after deserialization.
    private transient volatile Projection projection;
    // Tracks which column names to write. Updated on each schema change event.
    protected List<String> sinkColumnNames;
    // Writer-local partition indices: rebuilt on each applySchemaChange so that ADD COLUMN before
    // a partition column does not leave the partition key reading stale row positions. Defensive
    // copy in constructor — fileSinkConfig is shared across writer instances.
    protected List<Integer> partitionFieldsIndexInRow;

    /**
     * Lazily resolved: whether a subclass replaces {@link #generatorPartitionDir(SeaTunnelRow)}.
     */
    private Boolean partitionDirGeneratorOverridden;

    protected String jobId;
    protected int subTaskIndex;
    protected HadoopConf hadoopConf;
    protected HadoopFileSystemProxy hadoopFileSystemProxy;
    /** Template whose resources are already parsed; see {@link #getConfiguration(HadoopConf)}. */
    private transient Configuration parsedConfiguration;

    protected String transactionId;
    /** The uuid prefix to make sure same job different file sink will not conflict. */
    protected String uuidPrefix;

    protected String transactionDirectory;
    protected LinkedHashMap<String, String> needMoveFiles;
    protected LinkedHashMap<String, String> beingWrittenFile = new LinkedHashMap<>();
    private LinkedHashMap<String, List<String>> partitionDirAndValuesMap;
    protected SeaTunnelRowType seaTunnelRowType;
    protected TableSchema tableSchema;

    // Checkpoint id from engine is start with 1
    protected Long checkpointId = 0L;
    protected int partId = 0;
    protected int batchSize;
    protected boolean singleFileMode;
    protected int currentBatchSize = 0;

    public AbstractWriteStrategy(FileSinkConfig fileSinkConfig) {
        this.fileSinkConfig = fileSinkConfig;
        // Defensive copies — mutations in applySchemaChange must not affect FileSinkConfig
        // (FileSinkConfig instance is shared across writer instances in multi-writer mode)
        this.sinkColumnsIndexInRow = new ArrayList<>(fileSinkConfig.getSinkColumnsIndexInRow());
        this.sinkColumnNames = new ArrayList<>(fileSinkConfig.getSinkColumnList());
        this.partitionFieldsIndexInRow =
                fileSinkConfig.getPartitionFieldsIndexInRow() == null
                        ? new ArrayList<>()
                        : new ArrayList<>(fileSinkConfig.getPartitionFieldsIndexInRow());
        this.batchSize = fileSinkConfig.getBatchSize();
        this.compressFormat = fileSinkConfig.getCompressFormat();
        this.singleFileMode = fileSinkConfig.isSingleFileMode();
    }

    /**
     * init hadoop conf
     *
     * @param conf hadoop conf
     */
    @Override
    public void init(HadoopConf conf, String jobId, String uuidPrefix, int subTaskIndex) {
        this.hadoopConf = conf;
        this.hadoopFileSystemProxy = new HadoopFileSystemProxy(conf);
        this.jobId = jobId;
        this.subTaskIndex = subTaskIndex;
        this.uuidPrefix = uuidPrefix;
    }

    @Override
    public void write(SeaTunnelRow seaTunnelRow) throws FileConnectorException {
        if (currentBatchSize >= batchSize && !singleFileMode) {
            newFilePart();
            currentBatchSize = 0;
        }
        currentBatchSize++;
    }

    public synchronized void newFilePart() {
        this.partId++;
        beingWrittenFile.clear();
        log.debug("new file part: {}", partId);
    }

    protected SeaTunnelRowType buildSchemaWithRowType(
            SeaTunnelRowType seaTunnelRowType, List<Integer> sinkColumnsIndex) {
        SeaTunnelDataType<?>[] fieldTypes = seaTunnelRowType.getFieldTypes();
        String[] fieldNames = seaTunnelRowType.getFieldNames();
        List<String> newFieldNames = new ArrayList<>();
        List<SeaTunnelDataType<?>> newFieldTypes = new ArrayList<>();
        sinkColumnsIndex.forEach(
                index -> {
                    newFieldNames.add(fieldNames[index]);
                    newFieldTypes.add(fieldTypes[index]);
                });
        return new SeaTunnelRowType(
                newFieldNames.toArray(new String[0]),
                newFieldTypes.toArray(new SeaTunnelDataType[0]));
    }

    /**
     * use hadoop conf generate hadoop configuration
     *
     * <p>Callers get a fresh, independently mutable Configuration, because some of them mutate it
     * ({@code ParquetWriteStrategy#init} sets {@code AvroWriteSupport.WRITE_FIXED_AS_INT96}). The
     * expensive part is not the object but the resource load: the first property access on a new
     * Configuration parses {@code core-default.xml} and friends. Since this is called once per
     * output file, that parse used to be repeated for every file the subtask wrote. So parse once
     * and hand out copies — Hadoop's copy constructor clones the already-loaded properties instead
     * of re-reading the XML.
     *
     * @param hadoopConf hadoop conf
     * @return Configuration
     */
    @Override
    public Configuration getConfiguration(HadoopConf hadoopConf) {
        // The cache is only valid for the HadoopConf this strategy was initialised with.
        if (hadoopConf != this.hadoopConf) {
            return buildConfiguration(hadoopConf);
        }
        if (parsedConfiguration == null) {
            parsedConfiguration = buildConfiguration(hadoopConf);
        }
        return new Configuration(parsedConfiguration);
    }

    /**
     * Does the full, expensive work — the resource parse plus the extra options — for one
     * HadoopConf. This is the thing {@link #getConfiguration(HadoopConf)} caches, so it must stay
     * free of any per-output-file state.
     *
     * <p>Both steps read the same {@code hadoopConf}. That matters because {@link
     * HadoopConf#setExtraOptionsForConfiguration} does not only copy {@code extraOptions} in: it
     * also decides which keys an {@code hdfs-site.xml} resource may not overwrite, and those keys
     * are derived from the conf's own {@code getSchema()}, which every filesystem subclass
     * overrides. Taking them from a different conf would let that resource overwrite the very
     * properties {@code unsetUnwantedOverwritingProps} exists to protect.
     */
    private Configuration buildConfiguration(HadoopConf hadoopConf) {
        Configuration configuration = hadoopConf.toConfiguration();
        hadoopConf.setExtraOptionsForConfiguration(configuration);
        return configuration;
    }

    /**
     * set seaTunnelRowTypeInfo in writer
     *
     * @param catalogTable seaTunnelRowType
     */
    @Override
    public void setCatalogTable(CatalogTable catalogTable) {
        this.tableSchema = catalogTable.getTableSchema();
        this.seaTunnelRowType = catalogTable.getSeaTunnelRowType();
    }

    // ── Schema Evolution ──────────────────────────────────────────────────────────

    @Override
    public synchronized void applySchemaChange(SchemaChangeEvent event) throws IOException {
        if (!fileSinkConfig.isSchemaEvolutionEnabled()
                && !(event instanceof RestoreTableSchemaEvent)) {
            throw new UnsupportedOperationException(
                    "Received AlterTableEvent but schema_evolution_enabled=false at this sink. "
                            + "Either set schema_evolution_enabled=true to handle schema changes, "
                            + "or set schema-changes.enabled=false at the CDC source to suppress them.");
        }
        log.info(
                "[FileSchemaEvolution] applying {} — before: rowType={}, sinkColumns={}, indices={}",
                event.getClass().getSimpleName(),
                seaTunnelRowType,
                sinkColumnNames,
                sinkColumnsIndexInRow);

        // Step 1: flush + close all open writers; register partial files for commit.
        // Reuses the subclass finishAndCloseFile() — Parquet and ORC each close their own
        // beingWrittenWriter map entries and add to needMoveFiles there.
        // beingWrittenFile.clear() is in a finally block to guarantee it runs even if a writer
        // fails to close, so stale path entries never accumulate in the cache.
        try {
            finishAndCloseFile();
        } finally {
            beingWrittenFile.clear();
        }

        // Step 2: adopt the upstream's actual produced schema, propagated through the chain via
        // event.changeAfter (each transform's mapSchemaChangeEvent updates this field with its own
        // getProducedCatalogTable). This avoids order-divergence — applying ALTER locally would
        // append new cols at the end of the sink's catalog, but upstream's actual row has new
        // cols at the position upstream put them. Reading changeAfter directly aligns the sink's
        // catalog with the actual row layout.
        TableSchema previousTableSchema = this.tableSchema;
        if (event.getChangeAfter() != null) {
            this.tableSchema = event.getChangeAfter().getTableSchema();
        } else {
            // Fallback for events without changeAfter (older sources or events that bypass the
            // transform chain). Apply ALTER locally as before.
            this.tableSchema = new AlterTableSchemaEventHandler().reset(tableSchema).apply(event);
        }
        this.seaTunnelRowType = tableSchema.toPhysicalRowDataType();

        // Step 3: update sinkColumnNames to reflect the structural change.
        if (event instanceof RestoreTableSchemaEvent) {
            this.sinkColumnNames =
                    restoreSinkColumnNames(previousTableSchema, tableSchema, sinkColumnNames);
        } else {
            updateSinkColumnNames(event);
        }

        // Step 4: rebuild sinkColumnsIndexInRow from sinkColumnNames + new seaTunnelRowType.
        this.sinkColumnsIndexInRow = rebuildSinkColumnsIndex();
        // The cached projection is derived from the mapping above, so it has to be dropped.
        this.projection = null;

        // Step 4b: rebuild partitionFieldsIndexInRow so partition keys read from correct row
        // positions after ADD/DROP column shifts. Without this, ADD COLUMN before a partition
        // field causes generatorPartitionDir() to read the wrong field for the partition value.
        this.partitionFieldsIndexInRow = rebuildPartitionFieldsIndex();

        // Step 5: let subclasses invalidate any format-specific cached schema objects.
        onSchemaChanged();

        log.info(
                "[FileSchemaEvolution] applied — after: rowType={}, sinkColumns={}, sinkIndices={}, partitionIndices={}",
                seaTunnelRowType,
                sinkColumnNames,
                sinkColumnsIndexInRow,
                partitionFieldsIndexInRow);
    }

    /**
     * Hook for subclasses to invalidate format-specific cached schema objects after a schema
     * change. Default is a no-op. Override in ParquetWriteStrategy to null the cached Avro schema.
     * ORC does not need this because it calls buildSchemaWithRowType() on every write().
     */
    protected void onSchemaChanged() {
        // no-op by default
    }

    /**
     * Bounds-safe row field accessor. Returns null when {@code index >= row.getArity()}.
     *
     * <p>Used in write() loops of all format strategies to handle in-flight rows that were
     * serialised against an old (shorter) schema before a schema change event was processed.
     * Without this guard, row.getField(index) would throw ArrayIndexOutOfBoundsException.
     *
     * @param row the SeaTunnelRow being written
     * @param index the field index from sinkColumnsIndexInRow
     * @return the field value, or null if the row predates the schema change
     */
    protected Object getFieldSafe(SeaTunnelRow row, int index) {
        if (index >= row.getArity()) {
            return null;
        }
        return row.getField(index);
    }

    /**
     * Projects a row to only the sink columns, substituting null for any column whose index exceeds
     * the row's arity. This mirrors {@link SeaTunnelRow#copy(int[])} but is safe for in-flight
     * old-schema rows arriving after an ADD_COLUMN schema change event.
     *
     * <p>The returned row is always owned by the caller: it never aliases {@code row}, so a
     * strategy that retains the result - an extension that keeps the written row, or a changelog
     * serializer that holds an {@code UPDATE_BEFORE} row until the paired {@code UPDATE_AFTER}
     * arrives - is not affected when the caller reuses or mutates its own row. A built-in write
     * method whose serializer was traced to read the row only inside {@code write} calls {@link
     * #borrowProjectedRow(SeaTunnelRow)} instead and takes the fast path.
     */
    protected SeaTunnelRow safeProjectedRow(SeaTunnelRow row) {
        return copyProjectedRow(row, projection());
    }

    /**
     * Projects a row for a write method that serializes the row synchronously inside {@code write}
     * and never reads it again afterwards.
     *
     * <p>When the sink writes every column in row order and the row already has that width, the
     * projection is a no-op and the caller's row is returned as is, so the identity path allocates
     * neither an index array nor a projected row. Any other projection - reordered, narrower or an
     * old-schema row - returns the same owned row as {@link #safeProjectedRow(SeaTunnelRow)}.
     *
     * <p>The method is {@code final} on purpose: borrowing must be an explicit decision of the
     * write method that owns the serializer, never an inherited default. A subclass of a built-in
     * strategy keeps the owned-row contract of {@link #safeProjectedRow(SeaTunnelRow)} unless its
     * own write method asks for the borrowed row.
     *
     * @param row the row handed to {@code write}
     * @return the caller's row when the projection is an identity, otherwise an owned copy
     */
    protected final SeaTunnelRow borrowProjectedRow(SeaTunnelRow row) {
        Projection current = projection();
        if (current.identity && current.indices.length == row.getArity()) {
            return row;
        }
        return copyProjectedRow(row, current);
    }

    /**
     * Projects a row for a built-in write method, reserving the borrowed fast path for the audited
     * built-in runtime class.
     *
     * <p>A built-in {@code write} method used to call the overridable {@link
     * #safeProjectedRow(SeaTunnelRow)}, so an extension that overrode the hook and inherited the
     * built-in {@code write} method saw every row it wrote. Calling {@link
     * #borrowProjectedRow(SeaTunnelRow)} directly from those methods would silently skip such an
     * override. This helper keeps the fast path for the runtime class whose serializer was traced
     * and routes every subclass that inherits the method through the protected hook, so the
     * historical dispatch is preserved.
     *
     * @param row the row handed to {@code write}
     * @param auditedClass the built-in strategy class whose serializer only reads the row inside
     *     {@code write}
     * @return the caller's row when the audited built-in class writes an identity projection,
     *     otherwise an owned copy
     */
    protected final SeaTunnelRow projectedRowForWrite(SeaTunnelRow row, Class<?> auditedClass) {
        return getClass() == auditedClass ? borrowProjectedRow(row) : safeProjectedRow(row);
    }

    private SeaTunnelRow copyProjectedRow(SeaTunnelRow row, Projection current) {
        int[] indexMapping = current.indices;
        int arity = row.getArity();
        Object[] newFields = new Object[indexMapping.length];
        for (int i = 0; i < indexMapping.length; i++) {
            int index = indexMapping[i];
            newFields[i] = index < arity ? row.getField(index) : null;
        }
        SeaTunnelRow newRow = new SeaTunnelRow(newFields);
        newRow.setRowKind(row.getRowKind());
        newRow.setTableId(row.getTableId());
        newRow.setOptions(row.getOptions());
        return newRow;
    }

    /**
     * Returns the projection derived from {@link #sinkColumnsIndexInRow}, deriving it on first use
     * after the mapping changed. The mapping is fixed between schema changes, so the index array
     * and its identity flag are computed once per schema instead of once per record.
     */
    private Projection projection() {
        Projection current = this.projection;
        if (current == null) {
            List<Integer> columnIndexes = sinkColumnsIndexInRow;
            int[] indices = new int[columnIndexes.size()];
            boolean identity = true;
            for (int i = 0; i < indices.length; i++) {
                indices[i] = columnIndexes.get(i);
                identity &= indices[i] == i;
            }
            current = new Projection(indices, identity);
            this.projection = current;
        }
        return current;
    }

    private void updateSinkColumnNames(SchemaChangeEvent event) {
        if (event instanceof AlterTableAddColumnEvent) {
            AlterTableAddColumnEvent e = (AlterTableAddColumnEvent) event;
            String newCol = e.getColumn().getName();
            // Case-insensitive duplicate check — CDC sources may send names in any case
            boolean alreadyPresent =
                    sinkColumnNames.stream().anyMatch(c -> c.equalsIgnoreCase(newCol));
            if (!alreadyPresent) {
                if (e.isFirst()) {
                    sinkColumnNames.add(0, newCol);
                } else if (e.getAfterColumn() != null) {
                    int pos = indexOfIgnoreCase(sinkColumnNames, e.getAfterColumn());
                    sinkColumnNames.add(pos >= 0 ? pos + 1 : sinkColumnNames.size(), newCol);
                } else {
                    sinkColumnNames.add(newCol);
                }
            }
        } else if (event instanceof AlterTableDropColumnEvent) {
            // Case-insensitive removal: CDC sources may send column names in any case
            String toDrop = ((AlterTableDropColumnEvent) event).getColumn();
            boolean removed = sinkColumnNames.removeIf(c -> c.equalsIgnoreCase(toDrop));
            if (!removed) {
                log.warn(
                        "[FileSchemaEvolution] DROP event references unknown column '{}' — ignored",
                        toDrop);
            }
        } else if (event instanceof AlterTableChangeColumnEvent) {
            // RENAME (and optional MOVE): remove old name, insert new name at target position.
            // AlterTableChangeColumnEvent covers MySQL's CHANGE COLUMN which can rename and
            // reorder in one statement. Both the rename and the position change are applied.
            AlterTableChangeColumnEvent e = (AlterTableChangeColumnEvent) event;
            int idx = indexOfIgnoreCase(sinkColumnNames, e.getOldColumn());
            if (idx >= 0) {
                sinkColumnNames.remove(idx);
                String newName = e.getColumn().getName();
                if (e.isFirst()) {
                    sinkColumnNames.add(0, newName);
                } else if (e.getAfterColumn() != null) {
                    int afterIdx = indexOfIgnoreCase(sinkColumnNames, e.getAfterColumn());
                    sinkColumnNames.add(
                            afterIdx >= 0 ? afterIdx + 1 : sinkColumnNames.size(), newName);
                } else {
                    // No position change — restore at the same index
                    sinkColumnNames.add(idx, newName);
                }
            }
        } else if (event instanceof AlterTableModifyColumnEvent) {
            // TYPE change only — column name is unchanged, no list update needed
        } else if (event instanceof AlterTableColumnsEvent) {
            // Batch: apply each sub-event in order
            for (AlterTableColumnEvent sub : ((AlterTableColumnsEvent) event).getEvents()) {
                updateSinkColumnNames(sub);
            }
        }
    }

    private static List<String> restoreSinkColumnNames(
            TableSchema previousSchema,
            TableSchema restoredSchema,
            List<String> previousSinkColumnNames) {
        List<String> previousFields = Arrays.asList(previousSchema.getFieldNames());
        List<String> restoredFields = Arrays.asList(restoredSchema.getFieldNames());
        List<String> restoredSinkColumns = new ArrayList<>();
        for (String restoredField : restoredFields) {
            boolean previouslySelected =
                    previousSinkColumnNames.stream()
                            .anyMatch(column -> column.equalsIgnoreCase(restoredField));
            boolean newlyAdded =
                    previousFields.stream()
                            .noneMatch(column -> column.equalsIgnoreCase(restoredField));
            if (previouslySelected || newlyAdded) {
                restoredSinkColumns.add(restoredField);
            }
        }
        return restoredSinkColumns;
    }

    /** Case-insensitive indexOf for a list of column names. Returns -1 if not found. */
    private static int indexOfIgnoreCase(List<String> list, String name) {
        for (int i = 0; i < list.size(); i++) {
            if (list.get(i).equalsIgnoreCase(name)) {
                return i;
            }
        }
        return -1;
    }

    private List<Integer> rebuildSinkColumnsIndex() {
        String[] fieldNames = seaTunnelRowType.getFieldNames();
        Map<String, Integer> nameToIndex = new HashMap<>(fieldNames.length);
        for (int i = 0; i < fieldNames.length; i++) {
            nameToIndex.put(fieldNames[i].toLowerCase(), i);
        }
        List<Integer> newIndex = new ArrayList<>(sinkColumnNames.size());
        for (String col : sinkColumnNames) {
            Integer idx = nameToIndex.get(col.toLowerCase());
            if (idx != null) {
                newIndex.add(idx);
            }
            // Column not found in new rowType (e.g. just dropped) — skip silently
        }
        return newIndex;
    }

    /**
     * Rebuilds partition-field row indices from the configured partition column names against the
     * post-ALTER {@link #seaTunnelRowType}. Partition column NAMES are immutable (set once at job
     * start); only their row positions can shift when other columns are added/dropped.
     *
     * <p>Throws if a configured partition column has been dropped from the schema — a dropped
     * partition key would corrupt the partition tree, so we fail fast rather than silently writing
     * to the wrong directory.
     */
    private List<Integer> rebuildPartitionFieldsIndex() {
        List<String> partitionFieldList = fileSinkConfig.getPartitionFieldList();
        if (partitionFieldList == null || partitionFieldList.isEmpty()) {
            return new ArrayList<>();
        }
        String[] fieldNames = seaTunnelRowType.getFieldNames();
        Map<String, Integer> nameToIndex = new HashMap<>(fieldNames.length);
        for (int i = 0; i < fieldNames.length; i++) {
            nameToIndex.put(fieldNames[i].toLowerCase(), i);
        }
        List<Integer> newIndex = new ArrayList<>(partitionFieldList.size());
        for (String col : partitionFieldList) {
            Integer idx = nameToIndex.get(col.toLowerCase());
            if (idx == null) {
                throw new IllegalStateException(
                        "Schema evolution: partition column ["
                                + col
                                + "] is missing from the post-ALTER schema. "
                                + "Dropping or renaming a partition column is not supported. "
                                + "Available columns: "
                                + java.util.Arrays.toString(fieldNames));
            }
            newIndex.add(idx);
        }
        return newIndex;
    }

    /**
     * use seaTunnelRow generate partition directory
     *
     * @param seaTunnelRow seaTunnelRow
     * @return the map of partition directory
     */
    @Override
    public LinkedHashMap<String, List<String>> generatorPartitionDir(SeaTunnelRow seaTunnelRow) {
        // Use writer-local indices (not fileSinkConfig.getPartitionFieldsIndexInRow()): these get
        // rebuilt in applySchemaChange so they stay aligned with the post-ALTER row layout.
        List<Integer> partitionFieldsIndexInRow = this.partitionFieldsIndexInRow;
        LinkedHashMap<String, List<String>> partitionDirAndValuesMap = new LinkedHashMap<>(1);
        if (CollectionUtils.isEmpty(partitionFieldsIndexInRow)) {
            partitionDirAndValuesMap.put(FileBaseSinkOptions.NON_PARTITION, null);
            return partitionDirAndValuesMap;
        }
        List<String> partitionFieldList = fileSinkConfig.getPartitionFieldList();
        String partitionDirExpression = fileSinkConfig.getPartitionDirExpression();
        String[] keys = new String[partitionFieldList.size()];
        String[] values = new String[partitionFieldList.size()];
        for (int i = 0; i < partitionFieldList.size(); i++) {
            keys[i] = "k" + i;
            values[i] = "v" + i;
        }
        List<String> vals = new ArrayList<>(partitionFieldsIndexInRow.size());
        String partitionDir;
        // A nullable partition column is a legal schema, so a null value must not fail the job:
        // the directory name already renders null as the text "null", so the committed partition
        // values use the same text instead of dereferencing the null field.
        if (StringUtils.isBlank(partitionDirExpression)) {
            StringBuilder stringBuilder = new StringBuilder();
            for (int i = 0; i < partitionFieldsIndexInRow.size(); i++) {
                String partitionValue =
                        String.valueOf(seaTunnelRow.getFields()[partitionFieldsIndexInRow.get(i)]);
                stringBuilder.append(partitionFieldList.get(i)).append("=").append(partitionValue);
                if (i < partitionFieldsIndexInRow.size() - 1) {
                    stringBuilder.append("/");
                }
                vals.add(partitionValue);
            }
            partitionDir = stringBuilder.toString();
        } else {
            Map<String, String> valueMap = new HashMap<>(partitionFieldList.size() * 2);
            for (int i = 0; i < partitionFieldsIndexInRow.size(); i++) {
                String partitionValue =
                        String.valueOf(seaTunnelRow.getFields()[partitionFieldsIndexInRow.get(i)]);
                valueMap.put(keys[i], partitionFieldList.get(i));
                valueMap.put(values[i], partitionValue);
                vals.add(partitionValue);
            }
            partitionDir = VariablesSubstitute.substitute(partitionDirExpression, valueMap);
        }
        partitionDirAndValuesMap.put(partitionDir, vals);
        return partitionDirAndValuesMap;
    }

    /**
     * use transaction id generate file name
     *
     * @param transactionId transaction id
     * @return file name
     */
    @Override
    public final String generateFileName(String transactionId) {
        String fileNameExpression = fileSinkConfig.getFileNameExpression();
        FileFormat fileFormat = fileSinkConfig.getFileFormat();
        String suffix;
        if (StringUtils.isNotEmpty(fileSinkConfig.getFilenameExtension())) {
            suffix =
                    fileSinkConfig.getFilenameExtension().startsWith(".")
                            ? fileSinkConfig.getFilenameExtension()
                            : "." + fileSinkConfig.getFilenameExtension();
        } else {
            suffix = fileFormat.getSuffix();
            suffix = compressFormat.getCompressCodec() + suffix;
        }
        if (StringUtils.isBlank(fileNameExpression)) {
            return transactionId + suffix;
        }
        String timeFormat = fileSinkConfig.getFileNameTimeFormat();
        DateTimeFormatter df = DateTimeFormatter.ofPattern(timeFormat);
        String formattedDate = df.format(ZonedDateTime.now());
        Map<String, String> valuesMap = new HashMap<>();
        valuesMap.put(Constants.UUID, UUID.randomUUID().toString());
        valuesMap.put(Constants.NOW, formattedDate);
        valuesMap.put(timeFormat, formattedDate);
        valuesMap.put(FileBaseSinkOptions.TRANSACTION_EXPRESSION, transactionId);
        String substitute = VariablesSubstitute.substitute(fileNameExpression, valuesMap);
        if (!singleFileMode) {
            substitute += "_" + partId;
        }
        return substitute + suffix;
    }

    /**
     * prepare commit operation
     *
     * @return the file commit information
     */
    @SneakyThrows
    @Override
    public synchronized Optional<FileCommitInfo> prepareCommit() {
        if (this.needMoveFiles.isEmpty() && fileSinkConfig.isCreateEmptyFileWhenNoData()) {
            String filePath = createFilePathWithoutPartition();
            this.getOrCreateOutputStream(filePath);
        }
        this.finishAndCloseFile();
        LinkedHashMap<String, String> commitMap = new LinkedHashMap<>(this.needMoveFiles);
        LinkedHashMap<String, List<String>> copyMap =
                this.partitionDirAndValuesMap.entrySet().stream()
                        .collect(
                                Collectors.toMap(
                                        Map.Entry::getKey,
                                        e -> new ArrayList<>(e.getValue()),
                                        (e1, e2) -> e1,
                                        LinkedHashMap::new));
        return Optional.of(new FileCommitInfo(commitMap, copyMap, transactionDirectory));
    }

    /** abort prepare commit operation */
    @Override
    public synchronized void abortPrepare() {
        abortPrepare(transactionId);
    }

    /**
     * Abort prepare commit operation using transaction directory. Synchronized so a checkpoint
     * abort cannot delete the transaction directory (and clear in-flight file bookkeeping) while a
     * row write is still in progress on this strategy instance; see the class-level concurrency
     * contract note.
     *
     * @param transactionId transaction id
     */
    public synchronized void abortPrepare(String transactionId) {
        String transactionDir = getTransactionDir(transactionId);
        try {
            hadoopFileSystemProxy.deleteFile(transactionDir);
            cleanupTransactionParentDirectories(transactionDir);
        } catch (IOException e) {
            throw new FileConnectorException(
                    CommonErrorCodeDeprecated.WRITER_OPERATION_FAILED,
                    "Abort transaction "
                            + transactionId
                            + " error, delete transaction directory failed",
                    e);
        }
    }

    private void cleanupTransactionParentDirectories(String transactionDir) {
        Path uuidDir = new Path(transactionDir).getParent();
        if (uuidDir == null) {
            return;
        }
        Path jobDir = uuidDir.getParent();
        if (jobDir == null) {
            return;
        }
        cleanupEmptyDirectory(uuidDir);
        cleanupEmptyDirectory(jobDir);
    }

    private void cleanupEmptyDirectory(Path directory) {
        try {
            hadoopFileSystemProxy.deleteEmptyDirectory(directory.toString());
        } catch (IOException e) {
            log.warn("Failed to clean empty transaction parent directory: {}", directory, e);
        }
    }

    /**
     * when a checkpoint completed, file connector should begin a new transaction and generate new
     * transaction id
     *
     * @param checkpointId checkpoint id
     */
    public void beginTransaction(Long checkpointId) {
        this.checkpointId = checkpointId;
        this.transactionId = getTransactionId(checkpointId);
        this.transactionDirectory = getTransactionDir(this.transactionId);
        this.needMoveFiles = new LinkedHashMap<>();
        this.partitionDirAndValuesMap = new LinkedHashMap<>();
    }

    private String getTransactionId(Long checkpointId) {
        return "T"
                + FileBaseSinkOptions.TRANSACTION_ID_SPLIT
                + jobId
                + FileBaseSinkOptions.TRANSACTION_ID_SPLIT
                + uuidPrefix
                + FileBaseSinkOptions.TRANSACTION_ID_SPLIT
                + subTaskIndex
                + FileBaseSinkOptions.TRANSACTION_ID_SPLIT
                + checkpointId;
    }

    /**
     * when a checkpoint was triggered, snapshot the state of connector
     *
     * @param checkpointId checkpointId
     * @return the list of states
     */
    @Override
    public synchronized List<FileSinkState> snapshotState(long checkpointId) {
        LinkedHashMap<String, List<String>> commitMap =
                this.partitionDirAndValuesMap.entrySet().stream()
                        .collect(
                                Collectors.toMap(
                                        Map.Entry::getKey,
                                        e -> new ArrayList<>(e.getValue()),
                                        (e1, e2) -> e1,
                                        LinkedHashMap::new));
        ArrayList<FileSinkState> fileState =
                Lists.newArrayList(
                        new FileSinkState(
                                this.transactionId,
                                this.uuidPrefix,
                                this.checkpointId,
                                new LinkedHashMap<>(this.needMoveFiles),
                                commitMap,
                                this.getTransactionDir(transactionId)));
        this.beingWrittenFile.clear();
        this.beginTransaction(checkpointId + 1);
        return fileState;
    }

    /**
     * using transaction id generate transaction directory
     *
     * @param transactionId transaction id
     * @return transaction directory
     */
    private String getTransactionDir(@NonNull String transactionId) {
        String transactionDirectoryPrefix =
                getTransactionDirPrefix(fileSinkConfig.getTmpPath(), jobId, uuidPrefix);
        return String.join(
                File.separator, new String[] {transactionDirectoryPrefix, transactionId});
    }

    public static String getTransactionDirPrefix(String tmpPath, String jobId, String uuidPrefix) {
        String[] strings = new String[] {tmpPath, FileBaseSinkOptions.SEATUNNEL, jobId, uuidPrefix};
        return String.join(File.separator, strings);
    }

    public String createFilePathWithoutPartition() {
        return getPathWithPartitionInfo(null, true);
    }

    /**
     * Returns the file currently being written for this row.
     *
     * <p>This is on the per-row path of every row-based file sink strategy. A table without
     * partition columns always resolves to the same file, so it takes the already supported "no
     * partition" path directly instead of deriving the partition directory from the row first: that
     * derivation builds a map, copies its key set into an array and stringifies the key for every
     * single row, only to discard the result and return the constant {@link
     * FileBaseSinkOptions#NON_PARTITION} key.
     *
     * @param seaTunnelRow the row being written
     * @return the path of the file that receives this row
     */
    public String getOrCreateFilePathBeingWritten(@NonNull SeaTunnelRow seaTunnelRow) {
        if (canSkipPartitionDirGeneration()) {
            return getPathWithPartitionInfo(null, true);
        }
        LinkedHashMap<String, List<String>> dataPartitionDirAndValuesMap =
                generatorPartitionDir(seaTunnelRow);
        boolean noPartition =
                FileBaseSinkOptions.NON_PARTITION.equals(firstKey(dataPartitionDirAndValuesMap));
        return getPathWithPartitionInfo(dataPartitionDirAndValuesMap, noPartition);
    }

    /**
     * Whether the unpartitioned fast path applies to this writer.
     *
     * <p>{@link #generatorPartitionDir(SeaTunnelRow)} is public and overridable, and a subclass may
     * override it to derive a directory even when the table declares no partition columns. The fast
     * path must not bypass such an override, so it is only taken by a writer that uses the
     * implementation of this class.
     */
    protected boolean canSkipPartitionDirGeneration() {
        return CollectionUtils.isEmpty(partitionFieldsIndexInRow)
                && !overridesPartitionDirGenerator();
    }

    private boolean overridesPartitionDirGenerator() {
        Boolean overridden = partitionDirGeneratorOverridden;
        if (overridden == null) {
            try {
                overridden =
                        getClass()
                                        .getMethod("generatorPartitionDir", SeaTunnelRow.class)
                                        .getDeclaringClass()
                                != AbstractWriteStrategy.class;
            } catch (NoSuchMethodException e) {
                overridden = Boolean.FALSE;
            }
            partitionDirGeneratorOverridden = overridden;
        }
        return overridden;
    }

    /** Reads the single partition directory key of a one-entry map without copying the key set. */
    private static String firstKey(Map<String, ?> map) {
        return map.keySet().iterator().next().toString();
    }

    private String getPathWithPartitionInfo(
            LinkedHashMap<String, List<String>> dataPartitionDirAndValuesMap, boolean noPartition) {
        String beingWrittenFileKey =
                noPartition
                        ? FileBaseSinkOptions.NON_PARTITION
                        : firstKey(dataPartitionDirAndValuesMap);
        // get filePath from beingWrittenFile
        String beingWrittenFilePath = beingWrittenFile.get(beingWrittenFileKey);
        if (beingWrittenFilePath != null) {
            return beingWrittenFilePath;
        } else {
            String[] pathSegments =
                    new String[] {
                        transactionDirectory, beingWrittenFileKey, generateFileName(transactionId)
                    };
            String newBeingWrittenFilePath = String.join(File.separator, pathSegments);
            beingWrittenFile.put(beingWrittenFileKey, newBeingWrittenFilePath);
            if (!noPartition) {
                partitionDirAndValuesMap.putAll(dataPartitionDirAndValuesMap);
            }
            return newBeingWrittenFilePath;
        }
    }

    public String getTargetLocation(@NonNull String seaTunnelFilePath) {
        String tmpPath =
                seaTunnelFilePath.replaceAll(
                        Matcher.quoteReplacement(transactionDirectory),
                        Matcher.quoteReplacement(fileSinkConfig.getPath()));
        return tmpPath.replaceAll(
                FileBaseSinkOptions.NON_PARTITION + Matcher.quoteReplacement(File.separator), "");
    }

    @Override
    public long getCheckpointId() {
        return this.checkpointId;
    }

    @Override
    public FileSinkConfig getFileSinkConfig() {
        return fileSinkConfig;
    }

    @Override
    public HadoopFileSystemProxy getHadoopFileSystemProxy() {
        return hadoopFileSystemProxy;
    }

    @Override
    public void close() throws IOException {
        try {
            if (hadoopFileSystemProxy != null) {
                hadoopFileSystemProxy.close();
            }
        } catch (Exception ignore) {
        }
    }

    /**
     * Immutable projection of a row onto the sink columns, derived from {@code
     * sinkColumnsIndexInRow}. {@code identity} is true when the projection keeps every column in
     * row order, which makes the projection a copy of the row.
     */
    private static final class Projection {
        private final int[] indices;
        private final boolean identity;

        private Projection(int[] indices, boolean identity) {
            this.indices = indices;
            this.identity = identity;
        }
    }
}
