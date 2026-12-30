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

package org.apache.seatunnel.connectors.doris.sink.writer;

import org.apache.seatunnel.shade.com.google.common.hash.Hashing;
import org.apache.seatunnel.shade.com.google.common.util.concurrent.ThreadFactoryBuilder;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.SupportMultiTableSinkWriter;
import org.apache.seatunnel.api.sink.SupportSchemaEvolutionSinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.schema.handler.TableSchemaChangeEventDispatcher;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.doris.config.DorisSinkConfig;
import org.apache.seatunnel.connectors.doris.exception.DorisConnectorErrorCode;
import org.apache.seatunnel.connectors.doris.exception.DorisConnectorException;
import org.apache.seatunnel.connectors.doris.exception.DorisSchemaChangeException;
import org.apache.seatunnel.connectors.doris.rest.models.RespContent;
import org.apache.seatunnel.connectors.doris.schema.SchemaChangeManager;
import org.apache.seatunnel.connectors.doris.serialize.DorisSerializer;
import org.apache.seatunnel.connectors.doris.serialize.SeaTunnelRowSerializerFactory;
import org.apache.seatunnel.connectors.doris.sink.LoadStatus;
import org.apache.seatunnel.connectors.doris.sink.committer.DorisCommitInfo;
import org.apache.seatunnel.connectors.doris.util.HttpUtil;
import org.apache.seatunnel.connectors.doris.util.UnsupportedTypeConverterUtils;

import lombok.extern.slf4j.Slf4j;

import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.CRC32;

import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkState;

/**
 * Owns the stream-load handles and checkpoint label identity for one Doris sub-writer. New active
 * prefixes are bounded once; the raw identity restored from state remains available for cleanup.
 */
@Slf4j
public class DorisSinkWriter
        implements SinkWriter<SeaTunnelRow, DorisCommitInfo, DorisSinkState>,
                SupportMultiTableSinkWriter<Void>,
                SupportSchemaEvolutionSinkWriter {
    private static final int INITIAL_DELAY = 200;
    private static final List<String> DORIS_SUCCESS_STATUS =
            new ArrayList<>(Arrays.asList(LoadStatus.SUCCESS, LoadStatus.PUBLISH_TIMEOUT));
    private long lastCheckpointId;
    private DorisStreamLoad dorisStreamLoad;
    private DorisStreamLoad controlStreamLoad;
    private final DorisSinkConfig dorisSinkConfig;
    // Identity used for new loads and newly persisted writer state.
    private final String labelPrefix;
    // Exact old-state identity used by startup cleanup, never rewritten as an active prefix.
    private final String restoredLabelPrefix;
    private final LabelGenerator labelGenerator;
    private final int intervalTime;
    private DorisSerializer serializer;
    private final CatalogTable catalogTable;
    private final ScheduledExecutorService scheduledExecutorService;
    // Sticky terminal load failure shared between the writer thread and the background checkDone
    // scheduler. The first recorded failure wins atomically via compareAndSet and is never cleared
    // for the lifetime of this writer instance.
    private final AtomicReference<Exception> loadException = new AtomicReference<>();
    private TableSchema tableSchema;
    private final TablePath sinkTablePath;
    protected TableSchemaChangeEventDispatcher tableSchemaChanger =
            new TableSchemaChangeEventDispatcher();
    private SchemaChangeManager schemaChangeManager;
    private final DorisStreamLoadFactory streamLoadFactory;
    private String controlHostPort;
    // Set once this writer instance has logged the TIMESTAMP_TZ zone warning, and only then: a
    // schema without such columns leaves it unset, so a later schema change can still warn. It is
    // not shared across writers or kept in state, so a restored writer may warn again.
    private boolean timestampTzZoneWarningLogged;

    public DorisSinkWriter(
            SinkWriter.Context context,
            List<DorisSinkState> state,
            CatalogTable catalogTable,
            DorisSinkConfig dorisSinkConfig,
            String jobId) {
        this(
                context,
                state,
                catalogTable,
                dorisSinkConfig,
                jobId,
                catalogTable.getTablePath().getFullName(),
                defaultStreamLoadFactory());
    }

    public DorisSinkWriter(
            SinkWriter.Context context,
            List<DorisSinkState> state,
            CatalogTable catalogTable,
            DorisSinkConfig dorisSinkConfig,
            String jobId,
            String sourceTableId) {
        this(
                context,
                state,
                catalogTable,
                dorisSinkConfig,
                jobId,
                sourceTableId,
                defaultStreamLoadFactory());
    }

    DorisSinkWriter(
            SinkWriter.Context context,
            List<DorisSinkState> state,
            CatalogTable catalogTable,
            DorisSinkConfig dorisSinkConfig,
            String jobId,
            DorisStreamLoadFactory streamLoadFactory) {
        this(
                context,
                state,
                catalogTable,
                dorisSinkConfig,
                jobId,
                catalogTable.getTablePath().getFullName(),
                streamLoadFactory);
    }

    /**
     * Composes and bounds the active identity before opening native loads. Restored state keeps its
     * original prefix so initialization can clean both legacy and differing active transactions.
     */
    DorisSinkWriter(
            SinkWriter.Context context,
            List<DorisSinkState> state,
            CatalogTable catalogTable,
            DorisSinkConfig dorisSinkConfig,
            String jobId,
            String sourceTableId,
            DorisStreamLoadFactory streamLoadFactory) {
        this.dorisSinkConfig = dorisSinkConfig;
        this.catalogTable = catalogTable;
        this.lastCheckpointId = !state.isEmpty() ? state.get(0).getCheckpointId() : 0;
        log.info("restore checkpointId {}", lastCheckpointId);
        log.info("labelPrefix " + dorisSinkConfig.getLabelPrefix());
        String baseLabelPrefix =
                dorisSinkConfig.getLabelPrefix()
                        + "_"
                        + catalogTable.getTablePath().getFullName().replaceAll("\\.", "_")
                        + "_"
                        + jobId
                        + "_"
                        + context.getIndexOfSubtask();
        // A multi-table sink creates one writer per source table, and all of those writers share
        // the sink table, the job id and the subtask index. Derive the discriminator from the
        // source table identity so sub-writers are distinct, while the same writer keeps the same
        // prefix across attempts. The stable prefix is what lets a restarted writer abort
        // pre-committed transactions left by a failed attempt that never completed a checkpoint.
        this.labelPrefix =
                boundedLabelPrefix(
                        baseLabelPrefix + "_" + sourceTableDiscriminator(sourceTableId),
                        dorisSinkConfig.getEnable2PC());
        // A restored writer must abort the pre-committed transactions created with the prefix
        // persisted in its state. For a state written before the discriminator existed the
        // persisted prefix is the old, shared prefix; the new run still uses the stable one.
        String persistedLabelPrefix = state.isEmpty() ? null : state.get(0).getLabelPrefix();
        this.restoredLabelPrefix =
                persistedLabelPrefix == null || persistedLabelPrefix.isEmpty()
                        ? null
                        : persistedLabelPrefix;
        this.labelGenerator = new LabelGenerator(labelPrefix, dorisSinkConfig.getEnable2PC());
        this.scheduledExecutorService =
                new ScheduledThreadPoolExecutor(
                        1, new ThreadFactoryBuilder().setNameFormat("stream-load-check").build());
        this.serializer = createSerializer(dorisSinkConfig, catalogTable.getSeaTunnelRowType());
        this.intervalTime = dorisSinkConfig.getCheckInterval();
        this.tableSchema = catalogTable.getTableSchema();
        this.sinkTablePath = catalogTable.getTablePath();
        this.schemaChangeManager = new SchemaChangeManager(dorisSinkConfig);
        this.streamLoadFactory = streamLoadFactory;
        this.initializeLoad();
        if (!dorisSinkConfig.getEnable2PC()) {
            context.registerFlushAction(this::timerFlush);
        }
    }

    /**
     * Serializes a row into the current load, finishing full batches only in non-2PC mode. The
     * existing generator supplies every reopened load's uniqueness or checkpoint suffix.
     */
    @Override
    public void write(SeaTunnelRow element) throws IOException {
        checkLoadException();
        byte[] serialize =
                serializer.serialize(
                        dorisSinkConfig.isNeedsUnsupportedTypeCasting()
                                ? UnsupportedTypeConverterUtils.convertRow(element)
                                : element);
        if (Objects.isNull(serialize)) {
            return;
        }
        dorisStreamLoad.writeRecord(serialize);
        if (!dorisSinkConfig.getEnable2PC()
                && dorisStreamLoad.getRecordCount() >= dorisSinkConfig.getBatchSize()) {
            if (!dorisStreamLoad.enqueueFixedBatch()) {
                flush();
            }
            startLoad(labelGenerator.generateLabel(lastCheckpointId));
        }
    }

    /**
     * Preserves the existing non-2PC flush-before-DDL boundary and the 2PC JSON transaction
     * boundary while rebuilding the serializer for the resulting table schema.
     */
    @Override
    public void applySchemaChange(SchemaChangeEvent event) throws IOException {
        boolean restoreRuntimeSchema = event instanceof RestoreTableSchemaEvent;
        if (!restoreRuntimeSchema) {
            validateSchemaChangeCompatibility();
        }

        // The in-flight stream load may still buffer rows serialized with the previous schema.
        // In non-2PC mode each micro-batch is an independent load, so close the current load
        // first (committing the buffered rows against the still-unaltered table) before applying
        // the DDL, then reopen a fresh load so subsequent rows are loaded against the new schema.
        // Mixing schemas within a single load corrupts data (e.g. column mismatch for csv/dropped
        // columns). 2PC keeps a single transaction per checkpoint, so only name-based JSON loads
        // are allowed to cross a schema-change boundary.
        boolean flushBeforeSchemaChange = !dorisSinkConfig.getEnable2PC();
        if (flushBeforeSchemaChange) {
            flush();
        }

        this.tableSchema = tableSchemaChanger.reset(tableSchema).apply(event);
        SeaTunnelRowType seaTunnelRowType = tableSchema.toPhysicalRowDataType();
        this.serializer = createSerializer(this.dorisSinkConfig, seaTunnelRowType);

        if (!restoreRuntimeSchema) {
            try {
                schemaChangeManager.applySchemaChange(sinkTablePath, event);
            } catch (Exception e) {
                throw new DorisSchemaChangeException(
                        DorisConnectorErrorCode.SCHEMA_CHANGE_FAILED, "Failed to schemaChange", e);
            }
        }

        if (flushBeforeSchemaChange) {
            startLoad(labelGenerator.generateLabel(lastCheckpointId));
        }
    }

    /**
     * Finishes the current load and exposes its native transaction identity for 2PC commit. Empty
     * loads and non-2PC loads retain the existing no-committable behavior.
     */
    @Override
    public Optional<DorisCommitInfo> prepareCommit() throws IOException {
        RespContent respContent = flush();
        if (!dorisSinkConfig.getEnable2PC() || respContent == null) {
            return Optional.empty();
        }
        long txnId = respContent.getTxnId();

        return Optional.of(
                new DorisCommitInfo(
                        controlHostPort,
                        dorisStreamLoad.getDb(),
                        txnId,
                        dorisStreamLoad.getLabel()));
    }

    /**
     * Opens the next checkpoint label and snapshots the active prefix with the supplied checkpoint
     * id. The raw restored prefix is never substituted for the identity of newly emitted loads.
     */
    @Override
    public List<DorisSinkState> snapshotState(long checkpointId) {
        checkLoadException();
        checkState(dorisStreamLoad != null);
        // Some non-2PC engine adapters may snapshot without calling prepareCommit first.
        if (dorisStreamLoad.hasActiveCsvPipeline()) {
            try {
                flush();
            } catch (IOException e) {
                throw new DorisConnectorException(DorisConnectorErrorCode.STREAM_LOAD_FAILED, e);
            }
        }
        startLoad(labelGenerator.generateLabel(checkpointId + 1));
        this.lastCheckpointId = checkpointId;
        return Collections.singletonList(new DorisSinkState(labelPrefix, lastCheckpointId));
    }

    // visible for testing: allows injecting a mocked SchemaChangeManager to avoid real HTTP calls.
    void setSchemaChangeManager(SchemaChangeManager schemaChangeManager) {
        this.schemaChangeManager = schemaChangeManager;
    }

    // visible for testing
    Exception getLoadException() {
        return loadException.get();
    }

    /**
     * Cleans pending transactions under this writer's active identity in 2PC mode. Startup recovery
     * separately handles any raw restored identity before this writer begins accepting records.
     */
    @Override
    public void abortPrepare() {
        if (dorisSinkConfig.getEnable2PC()) {
            try {
                controlStreamLoad.abortPreCommit(labelPrefix, lastCheckpointId + 1);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    /**
     * Flushes non-2PC data before closing the scheduler and owned stream-load handles. Unchecked
     * flush failures are wrapped in {@link IOException} so engine task teardown can finish closing
     * remaining lifecycles while preserving the original failure as the cause.
     */
    @Override
    public void close() throws IOException {
        DorisStreamLoad dataLoad = dorisStreamLoad;
        DorisStreamLoad controlLoad = controlStreamLoad != dataLoad ? controlStreamLoad : null;
        try (Closeable closeControl = controlLoad == null ? null : controlLoad::close;
                Closeable closeData = dataLoad == null ? null : dataLoad::close;
                Closeable stopScheduler =
                        scheduledExecutorService == null
                                ? null
                                : scheduledExecutorService::shutdownNow) {
            if (!dorisSinkConfig.getEnable2PC()) {
                try {
                    flush();
                } catch (RuntimeException e) {
                    Exception recorded = loadException.get();
                    Throwable cause = recorded != null ? recorded : e;
                    throw new IOException(cause.getMessage(), cause);
                }
            }
        }
    }

    /**
     * Doris has no timezone-aware datetime type, so TIMESTAMP_TZ values are written as wall-clock
     * time in {@code sink.datetime-timezone}, or in the JVM default zone when it is unset. The JVM
     * zone can differ from the zone expected in Doris without any error, so say which zone is used.
     */
    static Optional<String> timestampTzZoneWarning(
            TablePath tablePath,
            SeaTunnelRowType rowType,
            ZoneId configuredZone,
            ZoneId jvmDefaultZone) {
        if (configuredZone != null) {
            return Optional.empty();
        }
        List<String> columns = new ArrayList<>();
        for (int i = 0; i < rowType.getTotalFields(); i++) {
            collectTimestampTzPaths(rowType.getFieldName(i), rowType.getFieldType(i), columns);
        }
        if (columns.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(
                String.format(
                        "Doris sink table %s has TIMESTAMP_TZ columns %s and "
                                + "'sink.datetime-timezone' is not set. These values are written "
                                + "as wall-clock time in the JVM default zone %s. If Doris expects "
                                + "another zone, set 'sink.datetime-timezone'.",
                        tablePath, columns, jvmDefaultZone));
    }

    private static DorisStreamLoadFactory defaultStreamLoadFactory() {
        return (hostPort, tablePath, sinkConfig, currentLabelGenerator) ->
                new DorisStreamLoad(
                        hostPort,
                        tablePath,
                        sinkConfig,
                        currentLabelGenerator,
                        new HttpUtil().getHttpClient());
    }

    /**
     * Stable 8-hex discriminator for a source table. CRC32 is enough to separate the source tables
     * of one job and keeps the label short; the value must not change across attempts.
     */
    private static String sourceTableDiscriminator(String sourceTableId) {
        CRC32 crc = new CRC32();
        String value = sourceTableId == null ? "" : sourceTableId;
        crc.update(value.getBytes(StandardCharsets.UTF_8));
        return String.format("%08x", crc.getValue());
    }

    /**
     * Opens the existing FE control and FE-or-BE data paths, then starts the next active label.
     * Initialization failures retain the existing handle cleanup and scheduler shutdown path.
     */
    private void initializeLoad() {
        List<String> feNodes =
                DorisNodeResolver.parseNodes(dorisSinkConfig.getFrontends(), "fenodes");
        Collections.shuffle(feNodes);
        DorisStreamLoad initializedDorisStreamLoad = null;
        DorisStreamLoad initializedControlStreamLoad = null;
        String initializedControlHostPort = feNodes.get(0);

        try {
            if (dorisSinkConfig.isDirectToBe()) {
                if (dorisSinkConfig.getEnable2PC()) {
                    InitializedStreamLoad controlHandle = initializeStreamLoad(feNodes, "FE", true);
                    initializedControlHostPort = controlHandle.hostPort;
                    initializedControlStreamLoad = controlHandle.streamLoad;
                }

                List<String> beNodes =
                        DorisNodeResolver.parseNodes(dorisSinkConfig.getBackends(), "benodes");
                Collections.shuffle(beNodes);
                InitializedStreamLoad dataHandle = initializeStreamLoad(beNodes, "BE", false);
                initializedDorisStreamLoad = dataHandle.streamLoad;
            } else {
                InitializedStreamLoad dataHandle =
                        initializeStreamLoad(feNodes, "FE", dorisSinkConfig.getEnable2PC());
                initializedControlHostPort = dataHandle.hostPort;
                initializedDorisStreamLoad = dataHandle.streamLoad;
                initializedControlStreamLoad = dataHandle.streamLoad;
            }

            this.controlHostPort = initializedControlHostPort;
            this.dorisStreamLoad = initializedDorisStreamLoad;
            this.controlStreamLoad = initializedControlStreamLoad;

            startLoad(labelGenerator.generateLabel(lastCheckpointId + 1));
            // when uploading data in streaming mode, we need to regularly detect whether there are
            // exceptions.
            scheduledExecutorService.scheduleWithFixedDelay(
                    this::checkDone, INITIAL_DELAY, intervalTime, TimeUnit.MILLISECONDS);
        } catch (RuntimeException e) {
            this.dorisStreamLoad = null;
            this.controlStreamLoad = null;
            cleanupInitializedStreamLoads(initializedDorisStreamLoad, initializedControlStreamLoad);
            throw e;
        }
    }

    private void validateSchemaChangeCompatibility() {
        if (!dorisSinkConfig.getEnable2PC()) {
            return;
        }
        String format = dorisSinkConfig.getStreamLoadProps().getProperty(LoadConstants.FORMAT_KEY);
        if (!LoadConstants.JSON.equalsIgnoreCase(format)) {
            throw new DorisSchemaChangeException(
                    DorisConnectorErrorCode.SCHEMA_CHANGE_FAILED,
                    String.format(
                            "Doris schema evolution with sink.enable-2pc=true only supports "
                                    + "stream load format=json, but current format is %s. "
                                    + "Use format=json or set sink.enable-2pc=false.",
                            format));
        }
    }

    private RespContent flush() throws IOException {
        checkLoadException();
        // disable exception checker before stop load.
        checkState(dorisStreamLoad != null);
        RespContent respContent;
        try {
            respContent = dorisStreamLoad.stopLoad();
        } catch (IOException | RuntimeException e) {
            if (!recordLoadException(e)) {
                checkLoadException();
            }
            throw e;
        }
        if (respContent != null && !DORIS_SUCCESS_STATUS.contains(respContent.getStatus())) {
            String errMsg =
                    String.format(
                            "stream load error: %s, see more in %s",
                            respContent.getMessage(), respContent.getErrorURL());
            DorisConnectorException exception =
                    new DorisConnectorException(DorisConnectorErrorCode.STREAM_LOAD_FAILED, errMsg);
            if (!recordLoadException(exception)) {
                checkLoadException();
            }
            throw exception;
        }
        return respContent;
    }

    /**
     * Finishes the current non-2PC Stream Load and opens a new one when the Zeta engine delivers a
     * timer flush signal.
     */
    private void timerFlush() throws IOException {
        checkLoadException();
        flush();
        startLoad(labelGenerator.generateLabel(lastCheckpointId));
    }

    private void startLoad(String label) {
        this.dorisStreamLoad.startLoad(label);
    }

    private void checkDone() {
        // the load future is done and checked in prepareCommit().
        // this will check error while loading.
        String errorMsg;
        log.debug("start timer checker, interval {} ms", intervalTime);
        if ((errorMsg = dorisStreamLoad.getLoadFailedMsg()) != null) {
            log.error("stream load finished unexpectedly: {}", errorMsg);
            // Stop the scheduler to prevent repeated error logging when downstream is unavailable.
            // Once loadException is set, subsequent write/flush/snapshotState calls will throw via
            // checkLoadException().
            recordLoadException(
                    new DorisConnectorException(
                            DorisConnectorErrorCode.STREAM_LOAD_FAILED, errorMsg));
        }
    }

    private boolean recordLoadException(Exception exception) {
        boolean recorded = loadException.compareAndSet(null, exception);
        if (scheduledExecutorService != null) {
            scheduledExecutorService.shutdownNow();
        }
        return recorded;
    }

    private void checkLoadException() {
        Exception recorded = loadException.get();
        if (recorded != null) {
            if (recorded instanceof RuntimeException) {
                throw (RuntimeException) recorded;
            }
            throw new RuntimeException("error while loading data.", recorded);
        }
    }

    private DorisSerializer createSerializer(
            DorisSinkConfig dorisSinkConfig, SeaTunnelRowType seaTunnelRowType) {
        if (!timestampTzZoneWarningLogged) {
            Optional<String> warning =
                    timestampTzZoneWarning(
                            catalogTable.getTablePath(),
                            seaTunnelRowType,
                            dorisSinkConfig.getDatetimeTimezone(),
                            ZoneId.systemDefault());
            if (warning.isPresent()) {
                log.warn(warning.get());
                timestampTzZoneWarningLogged = true;
            }
        }
        return SeaTunnelRowSerializerFactory.createSerializer(dorisSinkConfig, seaTunnelRowType);
    }

    /**
     * Collects the TIMESTAMP_TZ columns of a type, including nested ones, for the warning message
     * only. Nested paths use {@code .field} for row fields, {@code []} for array elements and
     * {@code .<key>} / {@code .<value>} for map keys and values; they are not configuration paths.
     */
    private static void collectTimestampTzPaths(
            String path, SeaTunnelDataType<?> type, List<String> paths) {
        switch (type.getSqlType()) {
            case TIMESTAMP_TZ:
                paths.add(path);
                break;
            case ROW:
                SeaTunnelRowType rowType = (SeaTunnelRowType) type;
                for (int i = 0; i < rowType.getTotalFields(); i++) {
                    collectTimestampTzPaths(
                            path + "." + rowType.getFieldName(i), rowType.getFieldType(i), paths);
                }
                break;
            case ARRAY:
                collectTimestampTzPaths(
                        path + "[]", ((ArrayType<?, ?>) type).getElementType(), paths);
                break;
            case MAP:
                MapType<?, ?> mapType = (MapType<?, ?>) type;
                collectTimestampTzPaths(path + ".<key>", mapType.getKeyType(), paths);
                collectTimestampTzPaths(path + ".<value>", mapType.getValueType(), paths);
                break;
            default:
                break;
        }
    }

    /**
     * Initializes a candidate node and cleans the exact restored and differing active prefixes when
     * required. A propagated cleanup failure closes that candidate before another node is tried.
     */
    private InitializedStreamLoad initializeStreamLoad(
            List<String> nodes, String nodeType, boolean abortPreCommitOnInit) {
        int nodeCount = nodes.size();
        for (int i = 0; i < nodeCount; i++) {
            String node = nodes.get(i);
            DorisStreamLoad streamLoad = null;
            try {
                log.info("Trying {} node {} for stream load.", nodeType, node);
                streamLoad =
                        streamLoadFactory.create(
                                node, catalogTable.getTablePath(), dorisSinkConfig, labelGenerator);
                if (abortPreCommitOnInit) {
                    streamLoad.abortPreCommit(
                            restoredLabelPrefix != null ? restoredLabelPrefix : labelPrefix,
                            lastCheckpointId + 1);
                    if (restoredLabelPrefix != null && !restoredLabelPrefix.equals(labelPrefix)) {
                        // A previous upgrade attempt may have pre-committed the new prefix before
                        // completing its first checkpoint. Clean both identities on every restore.
                        streamLoad.abortPreCommit(labelPrefix, lastCheckpointId + 1);
                    }
                }
                return new InitializedStreamLoad(node, streamLoad);
            } catch (Exception e) {
                closeStreamLoadQuietly(streamLoad, nodeType + " node " + node);
                if (i == nodeCount - 1) {
                    log.error("All {} {} nodes failed, no more nodes to try", nodeCount, nodeType);
                    throw new DorisConnectorException(
                            DorisConnectorErrorCode.STREAM_LOAD_FAILED, e);
                }
                log.error(
                        "stream load error for {} node: {} with exception: {}",
                        nodeType,
                        node,
                        e.getMessage());
            }
        }
        throw new DorisConnectorException(
                DorisConnectorErrorCode.SHOULD_NEVER_HAPPEN,
                "No Doris stream load node initialized.");
    }

    private void cleanupInitializedStreamLoads(
            DorisStreamLoad dataStreamLoad, DorisStreamLoad cleanupControlStreamLoad) {
        closeStreamLoadQuietly(dataStreamLoad, "data stream load");
        if (cleanupControlStreamLoad != dataStreamLoad) {
            closeStreamLoadQuietly(cleanupControlStreamLoad, "control stream load");
        }
        scheduledExecutorService.shutdownNow();
    }

    private void closeStreamLoadQuietly(DorisStreamLoad streamLoad, String streamLoadName) {
        if (streamLoad == null) {
            return;
        }
        try {
            streamLoad.close();
        } catch (IOException closeException) {
            log.warn(
                    "Failed to close {} during initialization cleanup.",
                    streamLoadName,
                    closeException);
        }
    }

    /**
     * Bounds newly created ASCII prefixes once per writer, leaving room for every label suffix.
     * Hash the complete identity so truncating long table paths does not merge distinct writers.
     * Restored prefixes are kept separately and must never be rewritten before aborting old loads.
     */
    private static String boundedLabelPrefix(String prefix, boolean enable2PC) {
        // A signed decimal long needs at most 20 characters; a signed base36 long needs 14.
        int maxPrefixLength = 128 - (enable2PC ? 21 : 36);
        if (prefix.length() <= maxPrefixLength || !prefix.matches("[-_A-Za-z0-9:]+")) {
            // Preserve existing invalid-character and server-specific Unicode label behavior.
            return prefix;
        }
        String digest = Hashing.sha256().hashString(prefix, StandardCharsets.UTF_8).toString();
        return prefix.substring(0, maxPrefixLength - digest.length() - 1) + "_" + digest;
    }

    /**
     * Carries the selected node and its initialized native handle together so the caller can retain
     * the correct control address and close partially initialized resources on failure.
     */
    private static final class InitializedStreamLoad {
        private final String hostPort;
        private final DorisStreamLoad streamLoad;

        private InitializedStreamLoad(String hostPort, DorisStreamLoad streamLoad) {
            this.hostPort = hostPort;
            this.streamLoad = streamLoad;
        }
    }
}
