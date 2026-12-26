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

package org.apache.seatunnel.connectors.seatunnel.cdc.postgres.source.reader;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.connectors.cdc.base.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.cdc.base.dialect.JdbcDataSourceDialect;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.relational.JdbcSourceEventDispatcher;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.reader.external.JdbcSourceFetchTaskContext;
import org.apache.seatunnel.connectors.cdc.base.source.split.SnapshotSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.seatunnel.cdc.postgres.config.PostgresSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.cdc.postgres.exception.PostgresConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.cdc.postgres.source.PostgresRelationSchemaChangeResolver;
import org.apache.seatunnel.connectors.seatunnel.cdc.postgres.source.PostgresRelationSchemaRecord;
import org.apache.seatunnel.connectors.seatunnel.cdc.postgres.source.offset.LsnOffset;
import org.apache.seatunnel.connectors.seatunnel.cdc.postgres.utils.PostgresRelationTypeNames;
import org.apache.seatunnel.connectors.seatunnel.cdc.postgres.utils.PostgresUtils;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.postgresql.PostgresConnectorConfig;
import io.debezium.connector.postgresql.PostgresErrorHandler;
import io.debezium.connector.postgresql.PostgresEventDispatcher;
import io.debezium.connector.postgresql.PostgresObjectUtils;
import io.debezium.connector.postgresql.PostgresOffsetContext;
import io.debezium.connector.postgresql.PostgresPartition;
import io.debezium.connector.postgresql.PostgresSchema;
import io.debezium.connector.postgresql.PostgresTaskContext;
import io.debezium.connector.postgresql.PostgresTopicSelector;
import io.debezium.connector.postgresql.RelationAwarePostgresSchema;
import io.debezium.connector.postgresql.TypeRegistry;
import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.connector.postgresql.connection.ReplicationConnection;
import io.debezium.connector.postgresql.spi.OffsetState;
import io.debezium.connector.postgresql.spi.SlotState;
import io.debezium.connector.postgresql.spi.Snapshotter;
import io.debezium.data.Envelope;
import io.debezium.heartbeat.DefaultHeartbeatConnectionProvider;
import io.debezium.heartbeat.Heartbeat;
import io.debezium.heartbeat.HeartbeatFactory;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.pipeline.metrics.DefaultChangeEventSourceMetricsFactory;
import io.debezium.pipeline.metrics.SnapshotChangeEventSourceMetrics;
import io.debezium.pipeline.source.spi.EventMetadataProvider;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import io.debezium.relational.history.TableChanges;
import io.debezium.schema.TopicSelector;
import io.debezium.util.LoggingContext;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.sql.SQLException;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;

import static io.debezium.connector.AbstractSourceInfo.SCHEMA_NAME_KEY;
import static io.debezium.connector.AbstractSourceInfo.TABLE_NAME_KEY;
import static io.debezium.connector.postgresql.PostgresConnectorConfig.DROP_SLOT_ON_STOP;
import static io.debezium.connector.postgresql.PostgresConnectorConfig.PLUGIN_NAME;
import static io.debezium.connector.postgresql.PostgresConnectorConfig.SLOT_NAME;
import static io.debezium.connector.postgresql.PostgresConnectorConfig.SNAPSHOT_MODE;
import static org.apache.seatunnel.connectors.seatunnel.cdc.postgres.utils.PostgresConnectionUtils.newPostgresValueConverterBuilder;

@Slf4j
public class PostgresSourceFetchTaskContext extends JdbcSourceFetchTaskContext {

    private static final String CONTEXT_NAME = "postgres-cdc-connector-task";

    private final PostgresConnection dataConnection;

    @Getter private ReplicationConnection replicationConnection;

    /**
     * Connector configuration scoped to the split currently being fetched.
     *
     * <p>Exactly-once snapshot splits replace only the table filter and replication slot name.
     */
    private PostgresConnectorConfig currentConnectorConfig;

    private final EventMetadataProvider metadataProvider;

    @Getter private Snapshotter snapshotter;
    private RelationAwarePostgresSchema databaseSchema;
    private PostgresOffsetContext offsetContext;
    private PostgresPartition partition;
    private TopicSelector<TableId> topicSelector;
    private JdbcSourceEventDispatcher<PostgresPartition> dispatcher;
    private PostgresEventDispatcher<TableId> pgEventDispatcher;
    private ChangeEventQueue<DataChangeEvent> queue;
    private PostgresErrorHandler errorHandler;

    @Getter private PostgresTaskContext taskContext;

    private SnapshotChangeEventSourceMetrics<PostgresPartition> snapshotChangeEventSourceMetrics;

    private PostgresConnection.PostgresValueConverterBuilder postgresValueConverterBuilder;

    private Collection<TableChanges.TableChange> engineHistory;

    // Suppresses duplicate RELATION messages within one task lifetime. Accessed only by the
    // single Debezium reader thread and cleared whenever the context is configured for a split.
    private final Map<TableId, Table> lastRelationSchemas = new HashMap<>();

    // The schema SeaTunnel had already propagated downstream before this task started. On restore,
    // checkpoint tables take precedence over live discovery so the first RELATION can reveal a
    // source/sink schema gap that occurred after the checkpoint.
    private final List<CatalogTable> relationSchemaBaseline;

    /**
     * Creates a PostgreSQL fetch context with the legacy constructor signature.
     *
     * <p>External callers may still construct this context directly. The empty history and empty
     * baseline keep that source-compatible path available while the dialect-owned path can pass
     * split-specific schema history and the pre-task relation schema baseline.
     */
    public PostgresSourceFetchTaskContext(
            JdbcSourceConfig sourceConfig,
            JdbcDataSourceDialect dataSourceDialect,
            PostgresConnection dataConnection) {
        this(
                sourceConfig,
                dataSourceDialect,
                dataConnection,
                Collections.emptyList(),
                Collections.emptyList());
    }

    public PostgresSourceFetchTaskContext(
            JdbcSourceConfig sourceConfig,
            JdbcDataSourceDialect dataSourceDialect,
            PostgresConnection dataConnection,
            Collection<TableChanges.TableChange> engineHistory,
            List<CatalogTable> relationSchemaBaseline) {
        super(sourceConfig, dataSourceDialect);
        this.dataConnection = dataConnection;
        this.currentConnectorConfig = (PostgresConnectorConfig) super.getDbzConnectorConfig();
        this.metadataProvider = PostgresObjectUtils.newEventMetadataProvider();
        this.engineHistory = engineHistory;
        this.relationSchemaBaseline = relationSchemaBaseline;
        this.postgresValueConverterBuilder =
                newPostgresValueConverterBuilder(
                        getDbzConnectorConfig(),
                        "postgres-source-fetch-task-context",
                        sourceConfig.getServerTimeZone());
    }

    @Override
    public void configure(SourceSplitBase sourceSplitBase) {
        this.currentConnectorConfig = createConnectorConfig(sourceSplitBase);
        super.registerDatabaseHistory(sourceSplitBase, dataConnection);
        lastRelationSchemas.clear();

        // initial stateful objects
        final PostgresConnectorConfig connectorConfig = getDbzConnectorConfig();
        PostgresConnectorConfig.SnapshotMode snapshotMode =
                PostgresConnectorConfig.SnapshotMode.parse(
                        connectorConfig.getConfig().getString(SNAPSHOT_MODE));
        this.snapshotter = snapshotMode.getSnapshotter(connectorConfig.getConfig());

        this.topicSelector = PostgresTopicSelector.create(connectorConfig);
        final TypeRegistry typeRegistry = dataConnection.getTypeRegistry();

        try {
            this.databaseSchema =
                    PostgresObjectUtils.newSchema(
                            dataConnection,
                            connectorConfig,
                            typeRegistry,
                            topicSelector,
                            postgresValueConverterBuilder.build(typeRegistry));
        } catch (SQLException e) {
            throw new SeaTunnelRuntimeException(PostgresConnectorErrorCode.NEW_SCHEMA_FAILED, e);
        }

        this.taskContext =
                PostgresObjectUtils.newTaskContext(connectorConfig, databaseSchema, topicSelector);
        this.offsetContext =
                loadStartingOffsetState(
                        new PostgresOffsetContext.Loader(connectorConfig), sourceSplitBase);
        this.partition = new PostgresPartition(connectorConfig.getLogicalName());

        // If in the snapshot read phase and enable exactly-once, the queue needs to be set to a
        // maximum size of `Integer.MAX_VALUE` (buffered a current snapshot all data). otherwise,
        // use the configuration queue size.
        final int queueSize =
                sourceSplitBase.isSnapshotSplit() && isExactlyOnce()
                        ? Integer.MAX_VALUE
                        : getSourceConfig().getDbzConnectorConfig().getMaxQueueSize();

        LoggingContext.PreviousContext previousContext =
                taskContext.configureLoggingContext(CONTEXT_NAME);
        try {
            OffsetState offsetState = null;
            if (offsetContext == null) {
                log.info("No previous offset found");
            } else {
                log.info("Found previous offset {}", offsetContext);
                offsetState = offsetContext.asOffsetState();
            }
            final SlotState slotInfo =
                    initSnapshotter(snapshotter, connectorConfig, offsetState, dataConnection);

            if (snapshotter.shouldStream()) {
                // The enumerator created the persistent slot before LOW. A replacement here
                // could silently skip the WAL between the snapshot and the incremental reader.
                if (sourceSplitBase.isIncrementalSplit()
                        && isExactlyOnce()
                        && getSourceConfig().getStartupConfig().getStartupMode()
                                == StartupMode.INITIAL
                        && slotInfo == null) {
                    throw new DebeziumException(
                            "Cannot verify PostgreSQL streaming slot '"
                                    + connectorConfig.getConfig().getString(SLOT_NAME)
                                    + "'. Restore the original slot or take a new initial snapshot.");
                }
                // we need to create the slot before we start streaming if it doesn't exist
                // otherwise we can't stream back changes happening while the snapshot is taking
                // place
                if (this.replicationConnection == null) {
                    PostgresConnectorConfig replicationConnectorConfig =
                            createReplicationConnectorConfig(sourceSplitBase);
                    PostgresTaskContext replicationTaskContext = this.taskContext;
                    if (replicationConnectorConfig != connectorConfig) {
                        replicationTaskContext =
                                PostgresObjectUtils.newTaskContext(
                                        replicationConnectorConfig,
                                        databaseSchema,
                                        PostgresTopicSelector.create(replicationConnectorConfig));
                    }
                    this.replicationConnection =
                            PostgresObjectUtils.createReplicationConnection(
                                    replicationTaskContext,
                                    dataConnection,
                                    snapshotter.shouldSnapshot(),
                                    replicationConnectorConfig);
                    if (slotInfo == null) {
                        try {
                            replicationConnection.createReplicationSlot().orElse(null);
                        } catch (SQLException ex) {
                            String message = "Creation of replication slot failed";
                            // PostgreSQL errors all have a 5-character SQLSTATE code, following the
                            // SQL standard specification
                            // https://www.postgresql.org/docs/current/errcodes-appendix.html
                            if ("42710".equals(ex.getSQLState())) {
                                message +=
                                        "; when setting up multiple connectors for the same database host, please make sure to use a distinct replication slot name for each.";
                                log.warn(message);
                            } else {
                                throw new DebeziumException(message, ex);
                            }
                        }
                    }
                }
            }

            try {
                dataConnection.commit();
            } catch (SQLException e) {
                throw new DebeziumException(e);
            }

            this.queue =
                    new ChangeEventQueue.Builder<DataChangeEvent>()
                            .pollInterval(connectorConfig.getPollInterval())
                            .maxBatchSize(connectorConfig.getMaxBatchSize())
                            .maxQueueSize(queueSize)
                            .maxQueueSizeInBytes(connectorConfig.getMaxQueueSizeInBytes())
                            .loggingContextSupplier(
                                    () -> taskContext.configureLoggingContext(CONTEXT_NAME))
                            // do not buffer any element, we use signal event
                            // .buffering()
                            .build();

            if (connectorConfig.isSchemaChangesHistoryEnabled()) {
                databaseSchema.setRelationChangeListener(this::dispatchRelationSchemaChange);
            }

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
                                    new DefaultHeartbeatConnectionProvider(dataConnection),
                                    null),
                            schemaNameAdjuster);

            this.pgEventDispatcher =
                    new PostgresEventDispatcher<>(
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
                                    new DefaultHeartbeatConnectionProvider(dataConnection),
                                    null),
                            schemaNameAdjuster);

            this.snapshotChangeEventSourceMetrics =
                    new DefaultChangeEventSourceMetricsFactory()
                            .getSnapshotMetrics(taskContext, queue, metadataProvider);

            this.errorHandler = new PostgresErrorHandler(connectorConfig, queue);
        } finally {
            previousContext.restore();
        }
    }

    /**
     * Reads the replication slot state and initializes the snapshotter with it. An invalidated slot
     * can never stream again, and reading its state would make Debezium retry for up to 30 minutes,
     * so its state is not read. Whether the job streams is only asked after {@code init}, because a
     * custom snapshotter may decide that from the state it is given.
     */
    static SlotState initSnapshotter(
            Snapshotter snapshotter,
            PostgresConnectorConfig connectorConfig,
            OffsetState offsetState,
            PostgresConnection dataConnection) {
        final String slotName = connectorConfig.getConfig().getString(SLOT_NAME);
        final Optional<String> invalidationReason =
                findSlotInvalidationReason(dataConnection, slotName);

        // Print out the server information
        SlotState slotInfo = null;
        try {
            if (log.isInfoEnabled()) {
                log.info(dataConnection.serverInfo().toString());
            }
            if (invalidationReason.isPresent()) {
                log.warn(
                        "Replication slot '{}' has been invalidated (reason: {})",
                        slotName,
                        invalidationReason.get());
            } else {
                PostgresConnectorConfig.LogicalDecoder logicalDecoder =
                        PostgresConnectorConfig.LogicalDecoder.parse(
                                connectorConfig.getConfig().getString(PLUGIN_NAME));
                slotInfo =
                        dataConnection.getReplicationSlotState(
                                slotName, logicalDecoder.getPostgresPluginName());
            }
        } catch (SQLException e) {
            log.warn(
                    "unable to load info of replication slot, Debezium will try to create the slot");
        }
        // if we have no initial offset, indicate that to Snapshotter by passing null
        snapshotter.init(connectorConfig, offsetState, slotInfo);

        if (invalidationReason.isPresent() && snapshotter.shouldStream()) {
            throw PostgresUtils.replicationSlotInvalidated(slotName, invalidationReason.get());
        }
        return slotInfo;
    }

    /** Returns the invalidation reason, or empty if the slot is usable or the check failed. */
    private static Optional<String> findSlotInvalidationReason(
            PostgresConnection dataConnection, String slotName) {
        try {
            return PostgresUtils.getReplicationSlotInvalidationReason(
                    dataConnection.connection(), slotName);
        } catch (SQLException e) {
            log.warn(
                    "Unable to check whether replication slot '{}' has been invalidated",
                    slotName,
                    e);
            try {
                // keep the connection usable for the slot state queries that follow
                dataConnection.rollback();
            } catch (SQLException rollbackException) {
                log.warn("Failed to roll back the slot check transaction", rollbackException);
            }
            return Optional.empty();
        }
    }

    @Override
    public PostgresSourceConfig getSourceConfig() {
        return (PostgresSourceConfig) sourceConfig;
    }

    public PostgresConnection getDataConnection() {
        return dataConnection;
    }

    public SnapshotChangeEventSourceMetrics<PostgresPartition>
            getSnapshotChangeEventSourceMetrics() {
        return snapshotChangeEventSourceMetrics;
    }

    @Override
    public PostgresConnectorConfig getDbzConnectorConfig() {
        return currentConnectorConfig;
    }

    @Override
    public PostgresOffsetContext getOffsetContext() {
        return offsetContext;
    }

    @Override
    public PostgresPartition getPartition() {
        return partition;
    }

    @Override
    public PostgresErrorHandler getErrorHandler() {
        return errorHandler;
    }

    @Override
    public PostgresSchema getDatabaseSchema() {
        return databaseSchema;
    }

    /** Enqueue a synthetic schema record when a streaming RELATION differs from tracked state. */
    private void dispatchRelationSchemaChange(Table table) {
        Table previousRelation = lastRelationSchemas.put(table.id(), table);
        if (previousRelation != null
                && RelationAwarePostgresSchema.hasSameRelationSchema(previousRelation, table)) {
            return;
        }
        if (previousRelation == null && hasSameBaselineSchema(table)) {
            return;
        }

        SourceRecord record =
                PostgresRelationSchemaRecord.create(
                        qualifyTypeNames(dataConnection, table),
                        partition.getSourcePartition(),
                        new HashMap<>(offsetContext.getOffset()),
                        topicSelector.topicNameFor(table.id()));
        try {
            queue.enqueue(new DataChangeEvent(record));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DebeziumException(
                    "Interrupted while dispatching PostgreSQL relation change for " + table.id(),
                    e);
        }
    }

    /**
     * Give user-defined column types their DDL spelling before a PostgreSQL sink copies them into
     * {@code ALTER TABLE ... ADD}. Debezium's own table keeps the bare names it resolves types by.
     */
    static Table qualifyTypeNames(PostgresConnection dataConnection, Table table) {
        try {
            Table qualified = PostgresRelationTypeNames.qualify(dataConnection.connection(), table);
            // The connection does not auto-commit; do not keep the lookup transaction open.
            dataConnection.commit();
            return qualified;
        } catch (SQLException e) {
            rollbackTypeNameLookup(dataConnection, e);
            throw new SeaTunnelRuntimeException(
                    PostgresConnectorErrorCode.RESOLVE_COLUMN_TYPE_NAME_FAILED,
                    "Failed to read the column type names of table " + table.id(),
                    e);
        } catch (SeaTunnelRuntimeException e) {
            rollbackTypeNameLookup(dataConnection, e);
            throw e;
        }
    }

    private static void rollbackTypeNameLookup(
            PostgresConnection dataConnection, Throwable failure) {
        try {
            dataConnection.rollback();
        } catch (SQLException rollbackException) {
            failure.addSuppressed(rollbackException);
        }
    }

    /** Compare the first RELATION for a table with initial or checkpoint-restored catalog state. */
    private boolean hasSameBaselineSchema(Table relation) {
        return relationSchemaBaseline.stream()
                .filter(
                        table ->
                                Objects.equals(
                                                table.getTablePath().getSchemaName(),
                                                PostgresRelationSchemaChangeResolver
                                                        .relationSchemaName(relation))
                                        && Objects.equals(
                                                table.getTablePath().getTableName(),
                                                relation.id().table()))
                .findFirst()
                .map(
                        table ->
                                PostgresRelationSchemaChangeResolver.hasSameCatalogSchema(
                                        table, relation))
                .orElse(false);
    }

    @Override
    public TableId getTableId(SourceRecord record) {
        Struct value = (Struct) record.value();
        Struct source = value.getStruct(Envelope.FieldName.SOURCE);
        String schemaName = source.getString(SCHEMA_NAME_KEY);
        String tableName = source.getString(TABLE_NAME_KEY);
        return new TableId(null, schemaName, tableName);
    }

    @Override
    public SeaTunnelRowType getSplitType(Table table) {
        return PostgresUtils.getSplitType(table);
    }

    @Override
    public JdbcSourceEventDispatcher<PostgresPartition> getDispatcher() {
        return dispatcher;
    }

    public PostgresEventDispatcher<TableId> getPgEventDispatcher() {
        return pgEventDispatcher;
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
        return PostgresUtils.getLsnPosition(sourceRecord);
    }

    @Override
    public void close() {
        try {
            closeReplicationConnection();
        } catch (Exception e) {
            log.warn("Failed to close connection", e);
        } finally {
            if (Objects.nonNull(databaseSchema)) {
                databaseSchema.setRelationChangeListener(null);
                databaseSchema.close();
            }
            if (Objects.nonNull(dataConnection)) {
                try {
                    this.dataConnection.close();
                } catch (Exception e) {
                    log.warn("Failed to close PostgreSQL data connection", e);
                }
            }
        }
    }

    /**
     * Clears the reference after the WAL reader has closed its connection so context cleanup cannot
     * apply the slot deletion policy a second time.
     */
    public void releaseReplicationConnection() {
        this.replicationConnection = null;
    }

    /**
     * Closes an unused temporary replication connection and drops its slot.
     *
     * <p>Incremental connections retain the configured Debezium lifecycle.
     */
    public void closeReplicationConnection() {
        try {
            if (Objects.nonNull(replicationConnection)) {
                replicationConnection.close();
            }
        } catch (Exception e) {
            throw new DebeziumException("Failed to close PostgreSQL replication connection", e);
        } finally {
            replicationConnection = null;
        }
        dropBackfillReplicationSlot();
    }

    /**
     * Verifies that the bounded reader's application-managed replication slot has been removed.
     *
     * <p>Debezium logs and swallows failures during replication connection shutdown. The bounded
     * snapshot path therefore performs an explicit idempotent drop and fails if an inactive slot
     * still remains.
     */
    public void dropBackfillReplicationSlot() {
        String currentSlotName = currentConnectorConfig.getConfig().getString(SLOT_NAME);
        String backfillSlotName = getSourceConfig().getSlotNameForBackfillTask();
        if (!isExactlyOnce() || !backfillSlotName.equals(currentSlotName)) {
            return;
        }

        PostgresConnectorConfig.LogicalDecoder logicalDecoder =
                PostgresConnectorConfig.LogicalDecoder.parse(
                        currentConnectorConfig.getConfig().getString(PLUGIN_NAME));
        try {
            SlotState slotState =
                    dataConnection.getReplicationSlotState(
                            backfillSlotName, logicalDecoder.getPostgresPluginName());
            if (slotState == null || dataConnection.dropReplicationSlot(backfillSlotName)) {
                return;
            }

            SlotState remainingSlot =
                    dataConnection.getReplicationSlotState(
                            backfillSlotName, logicalDecoder.getPostgresPluginName());
            if (remainingSlot != null) {
                throw new DebeziumException(
                        "Failed to drop PostgreSQL snapshot backfill replication slot "
                                + backfillSlotName);
            }
        } catch (SQLException e) {
            throw new DebeziumException(
                    "Failed to clean up PostgreSQL snapshot backfill replication slot "
                            + backfillSlotName,
                    e);
        }
    }

    /**
     * Uses a per-table application-managed slot only for an exactly-once snapshot split.
     *
     * <p>Incremental splits and non-exactly-once snapshots retain the configured streaming slot and
     * the original table filter.
     */
    private PostgresConnectorConfig createConnectorConfig(SourceSplitBase sourceSplitBase) {
        if (!(sourceSplitBase instanceof SnapshotSplit) || !isExactlyOnce()) {
            return (PostgresConnectorConfig) super.getDbzConnectorConfig();
        }

        SnapshotSplit snapshotSplit = (SnapshotSplit) sourceSplitBase;
        TableId tableId = snapshotSplit.getTableId();
        Configuration snapshotConfig =
                getSourceConfig()
                        .getDbzConfiguration()
                        .edit()
                        .with("table.include.list", exactTableIncludeList(tableId))
                        .with(SLOT_NAME, getSourceConfig().getSlotNameForBackfillTask())
                        // Keep Debezium from also dropping the configured publication. The
                        // snapshot task explicitly drops and verifies only its backfill slot.
                        .with(DROP_SLOT_ON_STOP, false)
                        // Heartbeat records do not belong to the bounded snapshot split.
                        .with(Heartbeat.HEARTBEAT_INTERVAL, 0)
                        .build();
        return new PostgresConnectorConfig(snapshotConfig);
    }

    /**
     * Creates the replication connection configuration for the current split.
     *
     * <p>The backfill dispatcher remains scoped to one table, but its replication connection keeps
     * the original captured-table filter. This prevents parallel {@code pgoutput} readers from
     * repeatedly replacing a shared publication with different single-table filters.
     */
    private PostgresConnectorConfig createReplicationConnectorConfig(
            SourceSplitBase sourceSplitBase) {
        if (!(sourceSplitBase instanceof SnapshotSplit) || !isExactlyOnce()) {
            return currentConnectorConfig;
        }

        Configuration replicationConfig =
                getSourceConfig()
                        .getDbzConfiguration()
                        .edit()
                        .with(SLOT_NAME, getSourceConfig().getSlotNameForBackfillTask())
                        .with(DROP_SLOT_ON_STOP, false)
                        .with(Heartbeat.HEARTBEAT_INTERVAL, 0)
                        .build();
        return new PostgresConnectorConfig(replicationConfig);
    }

    /** Loads the connector's persistent offset (if present) via the given loader. */
    private PostgresOffsetContext loadStartingOffsetState(
            PostgresOffsetContext.Loader loader, SourceSplitBase split) {
        Offset offset =
                split.isSnapshotSplit()
                        ? LsnOffset.INITIAL_OFFSET
                        : split.asIncrementalSplit().getStartupOffset();
        return loadOffsetContext(loader, offset);
    }

    /**
     * Loads a PostgreSQL offset after converting SeaTunnel's serialized string values to numbers.
     */
    public PostgresOffsetContext loadOffsetContext(Offset offset) {
        return loadOffsetContext(new PostgresOffsetContext.Loader(getDbzConnectorConfig()), offset);
    }

    /**
     * Converts the serialized SeaTunnel offset into the numeric map expected by Debezium.
     *
     * <p>Debezium casts LSN values to {@link Number}, so serialized strings cannot be passed
     * directly.
     */
    private PostgresOffsetContext loadOffsetContext(
            PostgresOffsetContext.Loader loader, Offset offset) {
        Map<String, String> offsetStrMap =
                Objects.requireNonNull(offset, "offset is null for the sourceSplitBase")
                        .getOffset();
        // Numeric offsets are stored as strings in split state; the resume operation is an enum.
        Map<String, Object> offsetMap = new HashMap<>();
        for (String key : offsetStrMap.keySet()) {
            String value = offsetStrMap.get(key);
            if (value != null) {
                offsetMap.put(
                        key,
                        PostgresOffsetContext.LAST_PROCESSED_MESSAGE_TYPE_KEY.equals(key)
                                ? value
                                : Long.parseLong(value));
            }
        }
        return loader.load(offsetMap);
    }

    /**
     * Returns a Debezium table filter that matches only the split's exact PostgreSQL identifier.
     */
    static String exactTableIncludeList(TableId tableId) {
        return Pattern.quote(tableId.schema() + "." + tableId.table());
    }
}
