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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.reader.fetch;

import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.connectors.cdc.base.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.dialect.JdbcDataSourceDialect;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.relational.JdbcSourceEventDispatcher;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.reader.external.JdbcSourceFetchTaskContext;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.utils.MySqlConnectionUtils;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.utils.MySqlUtils;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.EventHeader;
import io.debezium.connector.AbstractSourceInfo;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.mysql.GtidSet;
import io.debezium.connector.mysql.GtidUtils;
import io.debezium.connector.mysql.MySqlChangeEventSourceMetricsFactory;
import io.debezium.connector.mysql.MySqlConnection;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlDatabaseSchema;
import io.debezium.connector.mysql.MySqlErrorHandler;
import io.debezium.connector.mysql.MySqlOffsetContext;
import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.connector.mysql.MySqlStreamingChangeEventSourceMetrics;
import io.debezium.connector.mysql.MySqlTaskContext;
import io.debezium.connector.mysql.MySqlTopicSelector;
import io.debezium.data.Envelope;
import io.debezium.heartbeat.DefaultHeartbeatConnectionProvider;
import io.debezium.heartbeat.HeartbeatFactory;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.metrics.SnapshotChangeEventSourceMetrics;
import io.debezium.pipeline.source.spi.EventMetadataProvider;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Offsets;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import io.debezium.relational.history.TableChanges;
import io.debezium.schema.DataCollectionId;
import io.debezium.schema.SchemaChangeEvent;
import io.debezium.schema.TopicSelector;
import io.debezium.util.Collect;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset.BINLOG_FILENAME_OFFSET_KEY;
import static org.apache.seatunnel.connectors.seatunnel.cdc.mysql.utils.MySqlConnectionUtils.createBinaryClient;
import static org.apache.seatunnel.connectors.seatunnel.cdc.mysql.utils.MySqlConnectionUtils.createMySqlConnection;
import static org.apache.seatunnel.connectors.seatunnel.cdc.mysql.utils.MySqlConnectionUtils.findBinlogOffsetBytimestamp;

/** The context for fetch task that fetching data of snapshot split from MySQL data source. */
@Slf4j
public class MySqlSourceFetchTaskContext extends JdbcSourceFetchTaskContext {

    private static final Logger LOG = LoggerFactory.getLogger(MySqlSourceFetchTaskContext.class);
    private static final int BINLOG_FILE_SAMPLE_SIZE = 10;
    private static final Pattern BINLOG_NUMBER_PATTERN = Pattern.compile("^(.*?)(\\d+)$");

    private final MySqlConnection connection;
    private final BinaryLogClient binaryLogClient;
    private final MySqlEventMetadataProvider metadataProvider;
    private MySqlDatabaseSchema databaseSchema;
    private MySqlTaskContextImpl taskContext;
    private MySqlOffsetContext offsetContext;
    private SnapshotChangeEventSourceMetrics<MySqlPartition> snapshotChangeEventSourceMetrics;
    private MySqlStreamingChangeEventSourceMetrics streamingChangeEventSourceMetrics;
    private TopicSelector<TableId> topicSelector;
    private JdbcSourceEventDispatcher<MySqlPartition> dispatcher;
    private MySqlPartition mySqlPartition;
    private ChangeEventQueue<DataChangeEvent> queue;
    private MySqlErrorHandler errorHandler;
    private RelationalDatabaseConnectorConfig dbzConnectorConfig;
    private TimestampStartupPlan timestampStartupPlan = TimestampStartupPlan.none();

    public MySqlSourceFetchTaskContext(
            JdbcSourceConfig sourceConfig, JdbcDataSourceDialect dataSourceDialect) {
        super(sourceConfig, dataSourceDialect);
        this.dbzConnectorConfig = sourceConfig.getDbzConnectorConfig();
        this.connection = createMySqlConnection(sourceConfig.getDbzConfiguration());
        this.binaryLogClient = createBinaryClient(sourceConfig.getDbzConfiguration());
        this.metadataProvider = new MySqlEventMetadataProvider();
    }

    @Override
    public void configure(SourceSplitBase sourceSplitBase) {
        super.registerDatabaseHistory(sourceSplitBase, connection);

        // initial stateful objects
        final MySqlConnectorConfig connectorConfig = getDbzConnectorConfig();
        final boolean tableIdCaseInsensitive = connection.isTableIdCaseSensitive();
        this.topicSelector = MySqlTopicSelector.defaultSelector(connectorConfig);

        this.databaseSchema =
                MySqlConnectionUtils.createMySqlDatabaseSchema(
                        connectorConfig, tableIdCaseInsensitive);
        this.timestampStartupPlan =
                sourceSplitBase.isSnapshotSplit()
                        ? TimestampStartupPlan.none()
                        : buildTimestampStartupPlan(
                                getSourceConfig().getStartupConfig(),
                                sourceSplitBase.asIncrementalSplit(),
                                tableIdCaseInsensitive);
        this.offsetContext =
                loadStartingOffsetState(
                        new MySqlOffsetContext.Loader(connectorConfig), sourceSplitBase);
        this.mySqlPartition = new MySqlPartition(connectorConfig.getLogicalName());

        validateAndLoadDatabaseHistory(offsetContext, databaseSchema);

        this.taskContext =
                new MySqlTaskContextImpl(connectorConfig, databaseSchema, binaryLogClient);

        // If in the snapshot read phase and enable exactly-once, the queue needs to be set to a
        // maximum size of `Integer.MAX_VALUE` (buffered a current snapshot all data). otherwise,
        // use the configuration queue size.
        final int queueSize =
                sourceSplitBase.isSnapshotSplit() && isExactlyOnce()
                        ? Integer.MAX_VALUE
                        : getSourceConfig().getDbzConnectorConfig().getMaxQueueSize();
        this.queue =
                new ChangeEventQueue.Builder<DataChangeEvent>()
                        .pollInterval(connectorConfig.getPollInterval())
                        .maxBatchSize(connectorConfig.getMaxBatchSize())
                        .maxQueueSize(queueSize)
                        .maxQueueSizeInBytes(connectorConfig.getMaxQueueSizeInBytes())
                        .loggingContextSupplier(
                                () ->
                                        taskContext.configureLoggingContext(
                                                "mysql-cdc-connector-task"))
                        // do not buffer any element, we use signal event
                        // .buffering()
                        .build();
        this.dispatcher =
                new JdbcSourceEventDispatcher<>(
                        connectorConfig,
                        topicSelector,
                        databaseSchema,
                        queue,
                        connectorConfig.getTableFilters().dataCollectionFilter(),
                        DataChangeEvent::new,
                        metadataProvider,
                        new HeartbeatFactory<>(
                                connectorConfig,
                                topicSelector,
                                schemaNameAdjuster,
                                new DefaultHeartbeatConnectionProvider(connection),
                                null),
                        schemaNameAdjuster);

        final MySqlChangeEventSourceMetricsFactory changeEventSourceMetricsFactory =
                new MySqlChangeEventSourceMetricsFactory(
                        new MySqlStreamingChangeEventSourceMetrics(
                                taskContext, queue, metadataProvider));
        this.snapshotChangeEventSourceMetrics =
                changeEventSourceMetricsFactory.getSnapshotMetrics(
                        taskContext, queue, metadataProvider);
        this.streamingChangeEventSourceMetrics =
                (MySqlStreamingChangeEventSourceMetrics)
                        changeEventSourceMetricsFactory.getStreamingMetrics(
                                taskContext, queue, metadataProvider);
        this.errorHandler = new MySqlErrorHandler(connectorConfig, queue);
    }

    @Override
    public void close() {
        try {
            this.connection.close();
            this.binaryLogClient.disconnect();
        } catch (SQLException e) {
            log.warn("Failed to close connection", e);
        } catch (IOException e) {
            log.warn("Failed to close binaryLogClient", e);
        }
    }

    @Override
    public MySqlSourceConfig getSourceConfig() {
        return (MySqlSourceConfig) sourceConfig;
    }

    public MySqlConnection getConnection() {
        return connection;
    }

    public BinaryLogClient getBinaryLogClient() {
        return binaryLogClient;
    }

    public MySqlTaskContextImpl getTaskContext() {
        return taskContext;
    }

    public TimestampStartupPlan getTimestampStartupPlan() {
        return timestampStartupPlan;
    }

    @Override
    public MySqlConnectorConfig getDbzConnectorConfig() {
        return (MySqlConnectorConfig) super.getDbzConnectorConfig();
    }

    @Override
    public MySqlOffsetContext getOffsetContext() {
        return offsetContext;
    }

    @Override
    public MySqlPartition getPartition() {
        return mySqlPartition;
    }

    public SnapshotChangeEventSourceMetrics<MySqlPartition> getSnapshotChangeEventSourceMetrics() {
        return snapshotChangeEventSourceMetrics;
    }

    public MySqlStreamingChangeEventSourceMetrics getStreamingChangeEventSourceMetrics() {
        return streamingChangeEventSourceMetrics;
    }

    @Override
    public ErrorHandler getErrorHandler() {
        return errorHandler;
    }

    @Override
    public MySqlDatabaseSchema getDatabaseSchema() {
        return databaseSchema;
    }

    @Override
    public SeaTunnelRowType getSplitType(Table table) {
        return MySqlUtils.getSplitType(table, dbzConnectorConfig);
    }

    @Override
    public JdbcSourceEventDispatcher<MySqlPartition> getDispatcher() {
        return dispatcher;
    }

    @Override
    public ChangeEventQueue<DataChangeEvent> getQueue() {
        return queue;
    }

    @Override
    public Tables.TableFilter getTableFilter() {
        return getDbzConnectorConfig().getTableFilters().dataCollectionFilter();
    }

    @Override
    public Offset getStreamOffset(SourceRecord sourceRecord) {
        return MySqlUtils.getBinlogPosition(sourceRecord);
    }

    /** Loads the connector's persistent offset (if present) via the given loader. */
    private MySqlOffsetContext loadStartingOffsetState(
            MySqlOffsetContext.Loader loader, SourceSplitBase mySqlSplit) {
        Offset offset =
                mySqlSplit.isSnapshotSplit()
                        ? BinlogOffset.INITIAL_OFFSET
                        : getInitOffset(mySqlSplit);
        LOG.info("mysql cdc start at {}", offset);
        MySqlOffsetContext mySqlOffsetContext = loader.load(offset.getOffset());

        if (!isBinlogAvailable(mySqlOffsetContext)) {
            throw new IllegalStateException(
                    "The connector is trying to read binlog starting at "
                            + mySqlOffsetContext.getSourceInfo()
                            + ", but this is no longer "
                            + "available on the server. Reconfigure the connector to use a snapshot when needed.");
        }
        if (!mySqlSplit.isSnapshotSplit()
                && timestampStartupPlan != null
                && timestampStartupPlan.isRequiresTimestampSeek()) {
            Set<Offset> checkedOffsets = new HashSet<>(Collections.singleton(offset));
            for (Map.Entry<TableId, Offset> entry :
                    timestampStartupPlan.getConcreteTableBoundaries().entrySet()) {
                Offset concreteBoundary = entry.getValue();
                if (concreteBoundary == null
                        || concreteBoundary.isTimestampOffset()
                        || concreteBoundary.isNeverStop()
                        || BinlogOffset.INITIAL_OFFSET.equals(concreteBoundary)
                        || !checkedOffsets.add(concreteBoundary)) {
                    continue;
                }
                MySqlOffsetContext boundaryContext = loader.load(concreteBoundary.getOffset());
                if (!isBinlogAvailable(boundaryContext)) {
                    throw new IllegalStateException(
                            "The connector is trying to restore table "
                                    + entry.getKey()
                                    + " starting at "
                                    + boundaryContext.getSourceInfo()
                                    + ", but this is no longer available on the server. "
                                    + "Reconfigure the connector to use a snapshot when needed.");
                }
            }
        }
        return mySqlOffsetContext;
    }

    private Offset getInitOffset(SourceSplitBase mySqlSplit) {
        IncrementalSplit incrementalSplit = mySqlSplit.asIncrementalSplit();
        Offset splitStartupOffset = incrementalSplit.getStartupOffset();
        TimestampStartupPlan plan =
                timestampStartupPlan != null
                        ? timestampStartupPlan
                        : buildTimestampStartupPlan(
                                getSourceConfig().getStartupConfig(), incrementalSplit);
        if (plan.isRequiresTimestampSeek()) {
            long timestamp = plan.getSeekTimestamp();
            try (JdbcConnection jdbcConnection =
                    getDataSourceDialect().openJdbcConnection(getSourceConfig())) {
                BinlogOffset seekOffset =
                        findBinlogOffsetBytimestamp(jdbcConnection, binaryLogClient, timestamp);
                if (!plan.getConcreteTableBoundaries().isEmpty()) {
                    seekOffset =
                            resolvePhysicalTimestampSeekOffset(
                                    seekOffset,
                                    plan.getConcreteTableBoundaries().values(),
                                    connection.availableBinlogFiles());
                }
                return seekOffset;
            } catch (Exception e) {
                throw new SeaTunnelException(e);
            }
        } else if (plan.getOverrideInitialOffset() != null) {
            return plan.getOverrideInitialOffset();
        } else {
            return splitStartupOffset;
        }
    }

    /**
     * Clamps a timestamp-resolved binlog file seek so a mixed split never opens a binlog file
     * strictly later than an existing concrete table boundary on the same server (for example after
     * consecutive timestamp-mode restores where {@code startup.timestamp} was lowered and later
     * raised again).
     */
    public static BinlogOffset resolvePhysicalTimestampSeekOffset(
            BinlogOffset timestampSeekOffset,
            Collection<Offset> concreteBoundaries,
            List<String> availableBinlogFiles) {
        if (timestampSeekOffset == null
                || BinlogOffset.INITIAL_OFFSET.equals(timestampSeekOffset)
                || concreteBoundaries == null
                || concreteBoundaries.isEmpty()
                || availableBinlogFiles == null
                || availableBinlogFiles.isEmpty()) {
            return timestampSeekOffset;
        }
        String seekFilename = timestampSeekOffset.getFilename();
        if (seekFilename == null || seekFilename.isEmpty()) {
            return timestampSeekOffset;
        }
        int earliestIndex = availableBinlogFiles.indexOf(seekFilename);
        if (earliestIndex <= 0) {
            return timestampSeekOffset;
        }
        for (Offset boundary : concreteBoundaries) {
            if (!(boundary instanceof BinlogOffset)) {
                continue;
            }
            String boundaryFilename = ((BinlogOffset) boundary).getFilename();
            if (boundaryFilename == null || boundaryFilename.isEmpty()) {
                continue;
            }
            int boundaryIndex = availableBinlogFiles.indexOf(boundaryFilename);
            if (boundaryIndex >= 0 && boundaryIndex < earliestIndex) {
                earliestIndex = boundaryIndex;
            }
        }
        String earliestFilename = availableBinlogFiles.get(earliestIndex);
        if (earliestFilename.equals(seekFilename)) {
            return timestampSeekOffset;
        }
        return new BinlogOffset(earliestFilename, 0);
    }

    static boolean shouldResolveTimestampStartupOffset(
            StartupMode startupMode, Offset startupOffset) {
        return startupMode == StartupMode.TIMESTAMP
                && startupOffset instanceof BinlogOffset
                && ((BinlogOffset) startupOffset).isTimestampOffset();
    }

    public static TimestampStartupPlan buildTimestampStartupPlan(
            StartupConfig startupConfig, IncrementalSplit split) {
        return buildTimestampStartupPlan(startupConfig, split, false);
    }

    public static TimestampStartupPlan buildTimestampStartupPlan(
            StartupConfig startupConfig, IncrementalSplit split, boolean tableIdCaseInsensitive) {
        if (split == null) {
            return TimestampStartupPlan.none();
        }
        StartupMode startupMode = startupConfig == null ? null : startupConfig.getStartupMode();
        Long configuredTimestamp = startupConfig == null ? null : startupConfig.getTimestamp();
        Offset splitStartupOffset = split.getStartupOffset();
        boolean requiresTimestampSeek =
                shouldResolveTimestampStartupOffset(startupMode, splitStartupOffset);
        Map<TableId, Offset> tableStartupOffsets = split.getTableStartupOffsets();
        Map<TableId, String> emittedBoundaryTxIds = split.getEmittedBoundaryTransactionIds();
        Map<TableId, Long> savedPendingTimestamps = split.getPendingTableStartupTimestamps();
        List<TableId> capturedTables = split.getTableIds();

        if (capturedTables == null || capturedTables.isEmpty()) {
            if (requiresTimestampSeek && tableStartupOffsets.isEmpty()) {
                return new TimestampStartupPlan(
                        true,
                        configuredTimestamp,
                        true,
                        configuredTimestamp,
                        null,
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        tableIdCaseInsensitive);
            }
            return TimestampStartupPlan.none();
        }

        Map<TableId, Long> perTableStartupTimestamps = new HashMap<>();
        Map<TableId, Offset> concreteTableBoundaries = new HashMap<>();
        Map<TableId, String> concreteBoundaryTxIds = new HashMap<>();

        for (TableId tableId : capturedTables) {
            Long savedTs = savedPendingTimestamps.get(tableId);
            if (savedTs != null && savedTs >= 0L) {
                perTableStartupTimestamps.put(tableId, savedTs);
                continue;
            }
            Offset tableOffset = tableStartupOffsets.get(tableId);
            if (requiresTimestampSeek) {
                if (tableOffset == null || tableOffset.isTimestampOffset()) {
                    if (configuredTimestamp != null && configuredTimestamp >= 0L) {
                        perTableStartupTimestamps.put(tableId, configuredTimestamp);
                    }
                } else {
                    concreteTableBoundaries.put(tableId, tableOffset);
                    if (emittedBoundaryTxIds.containsKey(tableId)) {
                        concreteBoundaryTxIds.put(tableId, emittedBoundaryTxIds.get(tableId));
                    }
                }
            } else {
                Offset effectiveConcrete = tableOffset != null ? tableOffset : splitStartupOffset;
                if (effectiveConcrete != null && !effectiveConcrete.isTimestampOffset()) {
                    concreteTableBoundaries.put(tableId, effectiveConcrete);
                    if (emittedBoundaryTxIds.containsKey(tableId)) {
                        concreteBoundaryTxIds.put(tableId, emittedBoundaryTxIds.get(tableId));
                    }
                }
            }
        }

        if (perTableStartupTimestamps.isEmpty()) {
            Offset overrideInitialOffset = null;
            if (requiresTimestampSeek && concreteTableBoundaries.size() == capturedTables.size()) {
                for (Offset boundary : concreteTableBoundaries.values()) {
                    if (overrideInitialOffset == null
                            || (!boundary.equals(overrideInitialOffset)
                                    && boundary.isBefore(overrideInitialOffset))) {
                        overrideInitialOffset = boundary;
                    }
                }
                return new TimestampStartupPlan(
                        false,
                        null,
                        false,
                        null,
                        overrideInitialOffset,
                        Collections.emptyMap(),
                        concreteTableBoundaries,
                        concreteBoundaryTxIds,
                        tableIdCaseInsensitive);
            }
            boolean globalFallback =
                    requiresTimestampSeek
                            && concreteTableBoundaries.isEmpty()
                            && tableStartupOffsets.isEmpty();
            return new TimestampStartupPlan(
                    globalFallback,
                    globalFallback ? configuredTimestamp : null,
                    globalFallback,
                    globalFallback ? configuredTimestamp : null,
                    null,
                    Collections.emptyMap(),
                    concreteTableBoundaries,
                    concreteBoundaryTxIds,
                    tableIdCaseInsensitive);
        }

        boolean allTablesUseSameConfiguredTimestamp =
                requiresTimestampSeek
                        && concreteTableBoundaries.isEmpty()
                        && perTableStartupTimestamps.size() == capturedTables.size()
                        && configuredTimestamp != null
                        && perTableStartupTimestamps.values().stream()
                                .allMatch(configuredTimestamp::equals);
        if (allTablesUseSameConfiguredTimestamp) {
            return new TimestampStartupPlan(
                    true,
                    configuredTimestamp,
                    true,
                    configuredTimestamp,
                    null,
                    perTableStartupTimestamps,
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    tableIdCaseInsensitive);
        }

        Long seekTimestamp = configuredTimestamp;
        if (requiresTimestampSeek) {
            if (!perTableStartupTimestamps.isEmpty()) {
                long minPending =
                        perTableStartupTimestamps.values().stream()
                                .mapToLong(Long::longValue)
                                .min()
                                .orElse(0L);
                if (seekTimestamp == null || minPending < seekTimestamp) {
                    seekTimestamp = minPending;
                }
            }
            // Also clamp against the saved timestamp placeholder (second precision) so raising
            // startup.timestamp on restore does not seek past an earlier binlog file needed by
            // existing tables.
            if (splitStartupOffset instanceof BinlogOffset
                    && splitStartupOffset.getOffset().containsKey(BinlogOffset.TIMESTAMP_KEY)) {
                long savedPlaceholderSec = ((BinlogOffset) splitStartupOffset).getTimestamp();
                if (savedPlaceholderSec >= 0L) {
                    long savedPlaceholderMs = savedPlaceholderSec * 1000L;
                    if (seekTimestamp == null || savedPlaceholderMs < seekTimestamp) {
                        seekTimestamp = savedPlaceholderMs;
                    }
                }
            }
            if (seekTimestamp == null) {
                seekTimestamp = 0L;
            }
        }
        return new TimestampStartupPlan(
                requiresTimestampSeek,
                requiresTimestampSeek ? seekTimestamp : null,
                false,
                null,
                null,
                perTableStartupTimestamps,
                concreteTableBoundaries,
                concreteBoundaryTxIds,
                tableIdCaseInsensitive);
    }

    /** Immutable per-split timestamp startup plan shared by physical seek and binlog filtering. */
    public static final class TimestampStartupPlan {
        private static final TimestampStartupPlan NONE =
                new TimestampStartupPlan(
                        false,
                        null,
                        false,
                        null,
                        null,
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        false);

        private final boolean requiresTimestampSeek;
        private final Long seekTimestamp;
        private final boolean useGlobalRawTimestampFilter;
        private final Long globalRawTimestamp;
        private final Offset overrideInitialOffset;
        private final boolean tableIdCaseInsensitive;
        private final Map<TableId, Long> perTableStartupTimestamps;
        private final Map<TableId, Long> normalizedPerTableStartupTimestamps;
        private final Map<TableId, Offset> concreteTableBoundaries;
        private final Map<TableId, Offset> normalizedConcreteTableBoundaries;
        private final Map<TableId, String> normalizedConcreteBoundaryTxIds;

        private TimestampStartupPlan(
                boolean requiresTimestampSeek,
                Long seekTimestamp,
                boolean useGlobalRawTimestampFilter,
                Long globalRawTimestamp,
                Offset overrideInitialOffset,
                Map<TableId, Long> perTableStartupTimestamps,
                Map<TableId, Offset> concreteTableBoundaries,
                Map<TableId, String> concreteBoundaryTxIds,
                boolean tableIdCaseInsensitive) {
            this.requiresTimestampSeek = requiresTimestampSeek;
            this.seekTimestamp = seekTimestamp;
            this.useGlobalRawTimestampFilter = useGlobalRawTimestampFilter;
            this.globalRawTimestamp = globalRawTimestamp;
            this.overrideInitialOffset = overrideInitialOffset;
            this.tableIdCaseInsensitive = tableIdCaseInsensitive;
            this.perTableStartupTimestamps =
                    Collections.unmodifiableMap(new HashMap<>(perTableStartupTimestamps));
            this.concreteTableBoundaries =
                    Collections.unmodifiableMap(new HashMap<>(concreteTableBoundaries));

            Map<TableId, Long> normalizedPending = new HashMap<>();
            perTableStartupTimestamps.forEach(
                    (id, ts) -> normalizedPending.put(normalize(id, tableIdCaseInsensitive), ts));
            this.normalizedPerTableStartupTimestamps =
                    Collections.unmodifiableMap(normalizedPending);

            Map<TableId, Offset> normalizedBoundaries = new HashMap<>();
            concreteTableBoundaries.forEach(
                    (id, offset) ->
                            normalizedBoundaries.put(
                                    normalize(id, tableIdCaseInsensitive), offset));
            this.normalizedConcreteTableBoundaries =
                    Collections.unmodifiableMap(normalizedBoundaries);

            Map<TableId, String> normalizedTxIds = new HashMap<>();
            concreteBoundaryTxIds.forEach(
                    (id, txId) -> normalizedTxIds.put(normalize(id, tableIdCaseInsensitive), txId));
            this.normalizedConcreteBoundaryTxIds = Collections.unmodifiableMap(normalizedTxIds);
        }

        public static TimestampStartupPlan none() {
            return NONE;
        }

        public boolean isRequiresTimestampSeek() {
            return requiresTimestampSeek;
        }

        public Long getSeekTimestamp() {
            return seekTimestamp;
        }

        public boolean isUseGlobalRawTimestampFilter() {
            return useGlobalRawTimestampFilter;
        }

        public Long getGlobalRawTimestamp() {
            return globalRawTimestamp;
        }

        public boolean isUsePerTableTimestampFilter() {
            return !useGlobalRawTimestampFilter && !perTableStartupTimestamps.isEmpty();
        }

        public Offset getOverrideInitialOffset() {
            return overrideInitialOffset;
        }

        public Map<TableId, Long> getPerTableStartupTimestamps() {
            return perTableStartupTimestamps;
        }

        public Map<TableId, Offset> getConcreteTableBoundaries() {
            return concreteTableBoundaries;
        }

        public boolean shouldSkipRowEvent(TableId tableId, long eventTimestampMillis) {
            if (tableId == null || eventTimestampMillis == 0L) {
                return false;
            }
            Long targetTimestamp =
                    normalizedPerTableStartupTimestamps.get(
                            normalize(tableId, tableIdCaseInsensitive));
            return targetTimestamp != null
                    && targetTimestamp > 0L
                    && eventTimestampMillis < targetTimestamp;
        }

        public boolean shouldSkipSchemaChangeEvent(
                SchemaChangeEvent schemaChangeEvent,
                EventHeader eventHeader,
                BinlogOffset currentOffset,
                String currentRecordTxId) {
            if (!isUsePerTableTimestampFilter() || schemaChangeEvent == null) {
                return false;
            }
            Set<TableId> affectedTables = extractAffectedTables(schemaChangeEvent);
            if (affectedTables.isEmpty()) {
                return false;
            }
            String effectiveTxId =
                    currentRecordTxId != null
                            ? currentRecordTxId
                            : extractGtidFromSource(schemaChangeEvent.getSource());
            long eventTs = eventHeader == null ? 0L : eventHeader.getTimestamp();
            boolean sawSkippedTrackedTable = false;
            boolean sawKeptTrackedTable = false;
            for (TableId tableId : affectedTables) {
                TableId normalizedId = normalize(tableId, tableIdCaseInsensitive);
                Long pendingTs = normalizedPerTableStartupTimestamps.get(normalizedId);
                if (pendingTs != null) {
                    if (pendingTs > 0L && eventTs != 0L && eventTs < pendingTs) {
                        sawSkippedTrackedTable = true;
                    } else {
                        sawKeptTrackedTable = true;
                    }
                    continue;
                }
                Offset concreteBoundary = normalizedConcreteTableBoundaries.get(normalizedId);
                if (concreteBoundary != null) {
                    if (isProvablyAtOrBeforeConcreteBoundary(
                            currentOffset,
                            effectiveTxId,
                            concreteBoundary,
                            normalizedConcreteBoundaryTxIds.get(normalizedId))) {
                        sawSkippedTrackedTable = true;
                    } else {
                        sawKeptTrackedTable = true;
                    }
                }
            }
            if (sawSkippedTrackedTable && sawKeptTrackedTable) {
                LOG.warn(
                        "Schema change '{}' affects tables with conflicting recovery boundaries ({}); dispatching without skipping.",
                        schemaChangeEvent.getDdl(),
                        affectedTables);
                return false;
            }
            return sawSkippedTrackedTable;
        }

        private static Set<TableId> extractAffectedTables(SchemaChangeEvent schemaChangeEvent) {
            Set<TableId> affectedTables = new HashSet<>();
            if (schemaChangeEvent.getTables() != null) {
                for (Table table : schemaChangeEvent.getTables()) {
                    if (table != null && table.id() != null) {
                        affectedTables.add(table.id());
                    }
                }
            }
            if (schemaChangeEvent.getTableChanges() != null) {
                for (TableChanges.TableChange change : schemaChangeEvent.getTableChanges()) {
                    if (change.getId() != null) {
                        affectedTables.add(change.getId());
                    }
                    if (change.getPreviousId() != null) {
                        affectedTables.add(change.getPreviousId());
                    }
                }
            }
            return affectedTables;
        }

        private static String extractGtidFromSource(Struct source) {
            if (source == null
                    || source.schema() == null
                    || source.schema().field("gtid") == null) {
                return null;
            }
            String gtid = source.getString("gtid");
            return gtid == null || gtid.isEmpty() ? null : gtid;
        }

        private static boolean isProvablyAtOrBeforeConcreteBoundary(
                BinlogOffset currentOffset,
                String currentRecordTxId,
                Offset concreteBoundary,
                String boundaryTxId) {
            if (currentOffset == null || concreteBoundary == null) {
                return false;
            }
            if (boundaryTxId != null) {
                Optional<Boolean> atOrBefore =
                        currentOffset.isAtOrBeforeEmittedRecord(
                                currentRecordTxId, concreteBoundary, boundaryTxId);
                return atOrBefore.isPresent() && atOrBefore.get();
            }
            Optional<Boolean> afterBoundary =
                    currentOffset.isAfterWatermark(currentRecordTxId, concreteBoundary);
            if (afterBoundary.isPresent()) {
                return !afterBoundary.get();
            }
            return currentOffset.isAtOrBefore(concreteBoundary);
        }

        private static TableId normalize(TableId tableId, boolean caseInsensitive) {
            if (tableId == null || !caseInsensitive) {
                return tableId;
            }
            return new TableId(
                    tableId.catalog() == null ? null : tableId.catalog().toLowerCase(Locale.ROOT),
                    tableId.schema() == null ? null : tableId.schema().toLowerCase(Locale.ROOT),
                    tableId.table() == null ? null : tableId.table().toLowerCase(Locale.ROOT));
        }
    }

    private boolean isBinlogAvailable(MySqlOffsetContext offset) {
        String gtidStr = offset.gtidSet();
        if (gtidStr != null) {
            return checkGtidSet(offset);
        }

        return checkBinlogFilename(offset);
    }

    private boolean checkBinlogFilename(MySqlOffsetContext offset) {
        String binlogFilename = offset.getSourceInfo().getString(BINLOG_FILENAME_OFFSET_KEY);
        if (binlogFilename == null) {
            return true; // start at current position
        }
        if (binlogFilename.equals("")) {
            return true; // start at beginning
        }

        // Accumulate the available binlog filenames ...
        List<String> logNames = connection.availableBinlogFiles();

        // And compare with the one we're supposed to use ...
        boolean found = logNames.stream().anyMatch(binlogFilename::equals);
        if (!found) {
            LOG.warn(
                    "Connector requires binlog file '{}', but it is not available on the connected MySQL server. {}",
                    binlogFilename,
                    summarizeBinlogFiles(logNames));
            logBinlogNotAvailableDiagnostics(binlogFilename, logNames, offset);
        } else {
            LOG.info("MySQL has the binlog file '{}' required by the connector", binlogFilename);
        }
        return found;
    }

    private boolean checkGtidSet(MySqlOffsetContext offset) {
        String gtidStr = offset.gtidSet();

        if (gtidStr.trim().isEmpty()) {
            return true; // start at beginning ...
        }

        String availableGtidStr = connection.knownGtidSet();
        if (availableGtidStr == null || availableGtidStr.trim().isEmpty()) {
            // Last offsets had GTIDs but the server does not use them ...
            LOG.warn(
                    "Connector used GTIDs previously, but MySQL does not know of any GTIDs or they are not enabled");
            logGtidNotAvailableDiagnostics(offset);
            return false;
        }

        // Get the GTID set that is available in the server ...
        GtidSet availableGtidSet = new GtidSet(availableGtidStr);

        // GTIDs are enabled
        LOG.info("Merging server GTID set {} with restored GTID set {}", availableGtidSet, gtidStr);

        // Based on the current server's GTID, the GTID in MySqlOffsetContext is adjusted to ensure
        // the completeness of
        // the GTID. This is done to address the issue of being unable to recover from a checkpoint
        // in certain startup
        // modes.
        GtidSet gtidSet = GtidUtils.fixRestoredGtidSet(availableGtidSet, new GtidSet(gtidStr));
        LOG.info("Merged GTID set is {}", gtidSet);

        if (gtidSet.isContainedWithin(availableGtidSet)) {
            LOG.info(
                    "MySQL current GTID set {} does contain the GTID set {} required by the connector.",
                    availableGtidSet,
                    gtidSet);
            // The replication is concept of mysql master-slave replication protocol ...
            final GtidSet gtidSetToReplicate =
                    connection.subtractGtidSet(availableGtidSet, gtidSet);
            final GtidSet purgedGtidSet = connection.purgedGtidSet();
            LOG.info("Server has already purged {} GTIDs", purgedGtidSet);
            final GtidSet nonPurgedGtidSetToReplicate =
                    connection.subtractGtidSet(gtidSetToReplicate, purgedGtidSet);
            LOG.info(
                    "GTID set {} known by the server but not processed yet, for replication are available only GTID set {}",
                    gtidSetToReplicate,
                    nonPurgedGtidSetToReplicate);
            if (!gtidSetToReplicate.equals(nonPurgedGtidSetToReplicate)) {
                LOG.warn("Some of the GTIDs needed to replicate have been already purged");
                logGtidNotAvailableDiagnostics(offset);
                return false;
            }
            return true;
        }
        LOG.info("Connector last known GTIDs are {}, but MySQL has {}", gtidSet, availableGtidSet);
        logGtidNotAvailableDiagnostics(offset);
        return false;
    }

    private void logBinlogNotAvailableDiagnostics(
            String requiredBinlogFilename,
            List<String> availableBinlogFiles,
            MySqlOffsetContext offset) {
        LOG.warn(
                "MySQL-CDC diagnostic: requested starting offset sourceInfo={}",
                offset.getSourceInfo());
        LOG.warn(
                "MySQL-CDC diagnostic: debezium connection target host={}, port={}",
                getDbzConnectorConfig().hostname(),
                getDbzConnectorConfig().port());

        logMySqlServerIdentity();
        logMySqlBinlogRetentionVariables();
        logMySqlMasterStatus();
        logMySqlReplicationStatus();
        logBinlogRangeAnalysis(requiredBinlogFilename, availableBinlogFiles);
    }

    private void logGtidNotAvailableDiagnostics(MySqlOffsetContext offset) {
        LOG.warn(
                "MySQL-CDC diagnostic: GTID set is not available on server for restored offset. restored_gtid_set={}, sourceInfo={}",
                offset.gtidSet(),
                offset.getSourceInfo());
        LOG.warn(
                "MySQL-CDC diagnostic: debezium connection target host={}, port={}",
                getDbzConnectorConfig().hostname(),
                getDbzConnectorConfig().port());
        logMySqlServerIdentity();
        logMySqlBinlogRetentionVariables();
        logMySqlMasterStatus();
        logMySqlReplicationStatus();
    }

    private void logMySqlServerIdentity() {
        final String sql =
                "SELECT @@hostname AS hostname, @@port AS port, @@server_id AS server_id, "
                        + "@@server_uuid AS server_uuid, @@read_only AS read_only, "
                        + "@@super_read_only AS super_read_only, @@version AS version, "
                        + "@@gtid_mode AS gtid_mode";
        try {
            connection.query(
                    sql,
                    rs -> {
                        if (!rs.next()) {
                            return;
                        }
                        LOG.warn(
                                "MySQL-CDC diagnostic: connected to MySQL hostname={}, port={}, server_id={}, server_uuid={}, read_only={}, super_read_only={}, version={}, gtid_mode={}",
                                rs.getString("hostname"),
                                rs.getString("port"),
                                rs.getString("server_id"),
                                rs.getString("server_uuid"),
                                rs.getString("read_only"),
                                rs.getString("super_read_only"),
                                rs.getString("version"),
                                rs.getString("gtid_mode"));
                    });
        } catch (SQLException e) {
            LOG.warn(
                    "MySQL-CDC diagnostic: failed to query MySQL server identity: {}",
                    e.getMessage());
        }
    }

    private void logMySqlBinlogRetentionVariables() {
        logMySqlVariable("log_bin");
        logMySqlVariable("binlog_format");
        logMySqlVariable("binlog_expire_logs_seconds");
        logMySqlVariable("expire_logs_days");
    }

    private void logMySqlVariable(String variableName) {
        final String sql = String.format("SHOW VARIABLES LIKE '%s'", variableName);
        try {
            connection.query(
                    sql,
                    rs -> {
                        if (!rs.next()) {
                            LOG.warn("MySQL-CDC diagnostic: variable {} not found", variableName);
                            return;
                        }
                        LOG.warn(
                                "MySQL-CDC diagnostic: variable {}={}",
                                rs.getString(1),
                                rs.getString(2));
                    });
        } catch (SQLException e) {
            LOG.warn(
                    "MySQL-CDC diagnostic: failed to query variable {}: {}",
                    variableName,
                    e.getMessage());
        }
    }

    private void logMySqlMasterStatus() {
        try {
            connection.query(
                    "SHOW MASTER STATUS",
                    rs -> {
                        if (!rs.next()) {
                            LOG.warn(
                                    "MySQL-CDC diagnostic: SHOW MASTER STATUS returned empty result");
                            return;
                        }
                        String file = safeGetString(rs, "File");
                        String position = safeGetString(rs, "Position");
                        String gtidSet = safeGetString(rs, "Executed_Gtid_Set");
                        LOG.warn(
                                "MySQL-CDC diagnostic: master status file={}, position={}, executed_gtid_set={}",
                                file,
                                position,
                                gtidSet);
                    });
        } catch (SQLException e) {
            LOG.warn(
                    "MySQL-CDC diagnostic: failed to query SHOW MASTER STATUS: {}", e.getMessage());
        }
    }

    private void logMySqlReplicationStatus() {
        if (logReplicationStatus("SHOW REPLICA STATUS", "replica")) {
            return;
        }
        logReplicationStatus("SHOW SLAVE STATUS", "slave");
    }

    private boolean logReplicationStatus(String sql, String label) {
        try {
            final List<String> row = new ArrayList<>(8);
            connection.query(
                    sql,
                    rs -> {
                        if (!rs.next()) {
                            return;
                        }
                        String sourceHost =
                                firstNonNull(
                                        safeGetString(rs, "Source_Host"),
                                        safeGetString(rs, "Master_Host"));
                        String ioRunning =
                                firstNonNull(
                                        safeGetString(rs, "Replica_IO_Running"),
                                        safeGetString(rs, "Slave_IO_Running"));
                        String sqlRunning =
                                firstNonNull(
                                        safeGetString(rs, "Replica_SQL_Running"),
                                        safeGetString(rs, "Slave_SQL_Running"));
                        String relayMasterLogFile =
                                firstNonNull(
                                        safeGetString(rs, "Relay_Master_Log_File"),
                                        safeGetString(rs, "Master_Log_File"));
                        String execMasterLogPos =
                                firstNonNull(
                                        safeGetString(rs, "Exec_Master_Log_Pos"),
                                        safeGetString(rs, "Read_Master_Log_Pos"));
                        String retrievedGtidSet = safeGetString(rs, "Retrieved_Gtid_Set");
                        String executedGtidSet = safeGetString(rs, "Executed_Gtid_Set");

                        row.add("source_host=" + sourceHost);
                        row.add("io_running=" + ioRunning);
                        row.add("sql_running=" + sqlRunning);
                        row.add("relay_master_log_file=" + relayMasterLogFile);
                        row.add("exec_master_log_pos=" + execMasterLogPos);
                        if (retrievedGtidSet != null) {
                            row.add("retrieved_gtid_set=" + retrievedGtidSet);
                        }
                        if (executedGtidSet != null) {
                            row.add("executed_gtid_set=" + executedGtidSet);
                        }
                    });
            if (row.isEmpty()) {
                LOG.warn("MySQL-CDC diagnostic: {} status empty/unsupported", label);
                return true;
            }
            LOG.warn("MySQL-CDC diagnostic: {} status {}", label, String.join(", ", row));
            return true;
        } catch (SQLException e) {
            LOG.warn("MySQL-CDC diagnostic: {} failed: {}", sql, e.getMessage());
            return false;
        }
    }

    private void logBinlogRangeAnalysis(
            String requiredBinlogFilename, List<String> availableBinlogFiles) {
        BinlogFileNumber required = parseBinlogFileNumber(requiredBinlogFilename);
        if (required == null) {
            return;
        }

        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        boolean any = false;
        for (String file : availableBinlogFiles) {
            BinlogFileNumber parsed = parseBinlogFileNumber(file);
            if (parsed == null || !required.prefix.equals(parsed.prefix)) {
                continue;
            }
            any = true;
            min = Math.min(min, parsed.number);
            max = Math.max(max, parsed.number);
        }
        if (!any) {
            LOG.warn(
                    "MySQL-CDC diagnostic: cannot compare binlog sequence because available binlog filenames don't match required prefix '{}'",
                    required.prefix);
            return;
        }

        if (required.number < min) {
            LOG.warn(
                    "MySQL-CDC diagnostic: required binlog sequence {}{} is older than the earliest available {}{}; likely purged/expired binlog on server",
                    required.prefix,
                    required.number,
                    required.prefix,
                    min);
        } else if (required.number > max) {
            LOG.warn(
                    "MySQL-CDC diagnostic: required binlog sequence {}{} is newer than the latest available {}{}; possible connection to an out-of-date replica, proxy routing to different instance, or RESET MASTER",
                    required.prefix,
                    required.number,
                    required.prefix,
                    max);
        } else {
            LOG.warn(
                    "MySQL-CDC diagnostic: required binlog sequence {}{} is within available range {}{}..{}{} but missing; possible manual binlog deletion, binlog.index corruption, or connecting to a different MySQL instance intermittently",
                    required.prefix,
                    required.number,
                    required.prefix,
                    min,
                    required.prefix,
                    max);
        }
    }

    private static String summarizeBinlogFiles(List<String> files) {
        if (files == null || files.isEmpty()) {
            return "available binlog files: (empty)";
        }
        int total = files.size();
        int headCount = Math.min(BINLOG_FILE_SAMPLE_SIZE, total);
        int tailCount = Math.min(BINLOG_FILE_SAMPLE_SIZE, Math.max(0, total - headCount));

        List<String> head = files.subList(0, headCount);
        List<String> tail =
                tailCount > 0
                        ? files.subList(total - tailCount, total)
                        : java.util.Collections.emptyList();

        if (tail.isEmpty()) {
            return String.format(
                    "available binlog files: count=%d, sample=%s", total, String.join(", ", head));
        }
        return String.format(
                "available binlog files: count=%d, head=[%s], tail=[%s]",
                total, String.join(", ", head), String.join(", ", tail));
    }

    private static BinlogFileNumber parseBinlogFileNumber(String filename) {
        if (filename == null) {
            return null;
        }
        Matcher matcher = BINLOG_NUMBER_PATTERN.matcher(filename);
        if (!matcher.matches()) {
            return null;
        }
        String prefix = matcher.group(1);
        String numberStr = matcher.group(2);
        try {
            long number = Long.parseLong(numberStr);
            return new BinlogFileNumber(prefix, number);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static String safeGetString(java.sql.ResultSet rs, String columnLabel) {
        try {
            return rs.getString(columnLabel);
        } catch (SQLException e) {
            return null;
        }
    }

    private static String firstNonNull(String a, String b) {
        return a != null ? a : b;
    }

    private static class BinlogFileNumber {
        private final String prefix;
        private final long number;

        private BinlogFileNumber(String prefix, long number) {
            this.prefix = prefix;
            this.number = number;
        }
    }

    private void validateAndLoadDatabaseHistory(
            MySqlOffsetContext offset, MySqlDatabaseSchema schema) {
        schema.initializeStorage();
        schema.recover(Offsets.of(mySqlPartition, offset));
    }

    /** A subclass implementation of {@link MySqlTaskContext} which reuses one BinaryLogClient. */
    public class MySqlTaskContextImpl extends MySqlTaskContext {

        private final BinaryLogClient reusedBinaryLogClient;

        public MySqlTaskContextImpl(
                MySqlConnectorConfig config,
                MySqlDatabaseSchema schema,
                BinaryLogClient reusedBinaryLogClient) {
            super(config, schema);
            this.reusedBinaryLogClient = resetBinaryLogClient(reusedBinaryLogClient);
        }

        @Override
        public BinaryLogClient getBinaryLogClient() {
            return reusedBinaryLogClient;
        }

        /** reset the listener of binaryLogClient before fetch task start. */
        private BinaryLogClient resetBinaryLogClient(BinaryLogClient binaryLogClient) {
            Optional<Object> eventListenersField =
                    ReflectionUtils.getField(
                            binaryLogClient, BinaryLogClient.class, "eventListeners");
            eventListenersField.ifPresent(o -> ((List<BinaryLogClient.EventListener>) o).clear());
            Optional<Object> lifecycleListeners =
                    ReflectionUtils.getField(
                            binaryLogClient, BinaryLogClient.class, "lifecycleListeners");
            lifecycleListeners.ifPresent(
                    o -> ((List<BinaryLogClient.LifecycleListener>) o).clear());
            return binaryLogClient;
        }
    }

    /** Copied from debezium for accessing here. */
    public static class MySqlEventMetadataProvider implements EventMetadataProvider {
        public static final String SERVER_ID_KEY = "server_id";

        public static final String GTID_KEY = "gtid";
        public static final String BINLOG_FILENAME_OFFSET_KEY = "file";
        public static final String BINLOG_POSITION_OFFSET_KEY = "pos";
        public static final String BINLOG_ROW_IN_EVENT_OFFSET_KEY = "row";
        public static final String THREAD_KEY = "thread";
        public static final String QUERY_KEY = "query";

        @Override
        public Instant getEventTimestamp(
                DataCollectionId source, OffsetContext offset, Object key, Struct value) {
            if (value == null) {
                return null;
            }
            final Struct sourceInfo = value.getStruct(Envelope.FieldName.SOURCE);
            if (source == null) {
                return null;
            }
            final Long timestamp = sourceInfo.getInt64(AbstractSourceInfo.TIMESTAMP_KEY);
            return timestamp == null ? null : Instant.ofEpochMilli(timestamp);
        }

        @Override
        public Map<String, String> getEventSourcePosition(
                DataCollectionId source, OffsetContext offset, Object key, Struct value) {
            if (value == null) {
                return null;
            }
            final Struct sourceInfo = value.getStruct(Envelope.FieldName.SOURCE);
            if (source == null) {
                return null;
            }
            return Collect.hashMapOf(
                    BINLOG_FILENAME_OFFSET_KEY,
                    sourceInfo.getString(BINLOG_FILENAME_OFFSET_KEY),
                    BINLOG_POSITION_OFFSET_KEY,
                    Long.toString(sourceInfo.getInt64(BINLOG_POSITION_OFFSET_KEY)),
                    BINLOG_ROW_IN_EVENT_OFFSET_KEY,
                    Integer.toString(sourceInfo.getInt32(BINLOG_ROW_IN_EVENT_OFFSET_KEY)));
        }

        @Override
        public String getTransactionId(
                DataCollectionId source, OffsetContext offset, Object key, Struct value) {
            return ((MySqlOffsetContext) offset).getTransactionId();
        }
    }
}
