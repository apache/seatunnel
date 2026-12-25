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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.reader.fetch.binlog;

import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.relational.JdbcSourceEventDispatcher;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.reader.external.FetchTask;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkKind;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.reader.fetch.MySqlSourceFetchTaskContext;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.reader.fetch.scan.MySqlSnapshotFetchTask;

import org.apache.kafka.connect.data.Struct;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeader;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import io.debezium.DebeziumException;
import io.debezium.connector.mysql.MySqlConnection;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlOffsetContext;
import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.connector.mysql.MySqlStreamingChangeEventSource;
import io.debezium.connector.mysql.MySqlStreamingChangeEventSourceMetrics;
import io.debezium.connector.mysql.MySqlTaskContext;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.source.spi.ChangeEventSource;
import io.debezium.relational.TableId;
import io.debezium.schema.SchemaChangeEvent;
import io.debezium.util.Clock;
import lombok.extern.slf4j.Slf4j;

import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;

import static org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset.NO_STOPPING_OFFSET;

@Slf4j
public class MySqlBinlogFetchTask implements FetchTask<SourceSplitBase> {
    private final IncrementalSplit split;
    private volatile boolean taskRunning = false;

    public MySqlBinlogFetchTask(IncrementalSplit split) {
        this.split = split;
    }

    @Override
    public void execute(FetchTask.Context context) throws Exception {
        MySqlSourceFetchTaskContext sourceFetchContext = (MySqlSourceFetchTaskContext) context;
        taskRunning = true;
        MySqlStreamingChangeEventSource mySqlStreamingChangeEventSource;

        StartupConfig startupConfig = sourceFetchContext.getSourceConfig().getStartupConfig();
        MySqlSourceFetchTaskContext.TimestampStartupPlan startupPlan =
                sourceFetchContext.getTimestampStartupPlan();
        if (startupPlan == null) {
            startupPlan =
                    MySqlSourceFetchTaskContext.buildTimestampStartupPlan(startupConfig, split);
        }
        // Check if we need bounded read (stop at specific position or timestamp)
        boolean isBoundedRead = !NO_STOPPING_OFFSET.equals(split.getStopOffset());

        if (startupPlan.isUseGlobalRawTimestampFilter()) {
            if (isBoundedRead) {
                // Both timestamp startup and a specific stop offset: apply the timestamp filter
                // inside the bounded reader so the job still terminates at the stop offset
                // (instead of running forever).
                log.info(
                        "Starting MySQL binlog reader with timestamp filter {} and bounded read, stop offset: {}",
                        startupPlan.getGlobalRawTimestamp(),
                        split.getStopOffset());
                mySqlStreamingChangeEventSource =
                        new BoundedMySqlStreamingChangeEventSource(
                                sourceFetchContext.getDbzConnectorConfig(),
                                sourceFetchContext.getConnection(),
                                sourceFetchContext.getDispatcher(),
                                sourceFetchContext.getErrorHandler(),
                                Clock.SYSTEM,
                                sourceFetchContext.getTaskContext(),
                                sourceFetchContext.getStreamingChangeEventSourceMetrics(),
                                split,
                                startupPlan.getGlobalRawTimestamp(),
                                null,
                                startupPlan.isRequiresTimestampSeek());
            } else {
                log.info(
                        "Starting MySQL binlog reader,with timestamp filter {}",
                        startupPlan.getGlobalRawTimestamp());

                mySqlStreamingChangeEventSource =
                        new TimestampFilterMySqlStreamingChangeEventSource(
                                sourceFetchContext.getDbzConnectorConfig(),
                                sourceFetchContext.getConnection(),
                                sourceFetchContext.getDispatcher(),
                                sourceFetchContext.getErrorHandler(),
                                Clock.SYSTEM,
                                sourceFetchContext.getTaskContext(),
                                sourceFetchContext.getStreamingChangeEventSourceMetrics(),
                                startupPlan.getGlobalRawTimestamp());
            }
        } else if (isBoundedRead) {
            // Bounded read: stop at specific offset (with optional per-table timestamp filtering)
            log.info(
                    "Starting MySQL binlog reader with bounded read, stop offset: {}, per-table timestamp filters: {}",
                    split.getStopOffset(),
                    startupPlan.getPerTableStartupTimestamps());
            mySqlStreamingChangeEventSource =
                    new BoundedMySqlStreamingChangeEventSource(
                            sourceFetchContext.getDbzConnectorConfig(),
                            sourceFetchContext.getConnection(),
                            sourceFetchContext.getDispatcher(),
                            sourceFetchContext.getErrorHandler(),
                            Clock.SYSTEM,
                            sourceFetchContext.getTaskContext(),
                            sourceFetchContext.getStreamingChangeEventSourceMetrics(),
                            split,
                            null,
                            startupPlan.isUsePerTableTimestampFilter() ? startupPlan : null,
                            startupPlan.isRequiresTimestampSeek());
        } else if (startupPlan.isUsePerTableTimestampFilter()) {
            log.info(
                    "Starting MySQL binlog reader with per-table timestamp filter {}",
                    startupPlan.getPerTableStartupTimestamps());
            mySqlStreamingChangeEventSource =
                    new PerTableTimestampFilterMySqlStreamingChangeEventSource(
                            sourceFetchContext.getDbzConnectorConfig(),
                            sourceFetchContext.getConnection(),
                            sourceFetchContext.getDispatcher(),
                            sourceFetchContext.getErrorHandler(),
                            Clock.SYSTEM,
                            sourceFetchContext.getTaskContext(),
                            sourceFetchContext.getStreamingChangeEventSourceMetrics(),
                            startupPlan);
        } else {
            mySqlStreamingChangeEventSource =
                    new MySqlStreamingChangeEventSource(
                            sourceFetchContext.getDbzConnectorConfig(),
                            sourceFetchContext.getConnection(),
                            sourceFetchContext.getDispatcher(),
                            sourceFetchContext.getErrorHandler(),
                            Clock.SYSTEM,
                            sourceFetchContext.getTaskContext(),
                            sourceFetchContext.getStreamingChangeEventSourceMetrics());
        }

        BinlogSplitChangeEventSourceContext changeEventSourceContext =
                new BinlogSplitChangeEventSourceContext();

        sourceFetchContext
                .getBinaryLogClient()
                .registerLifecycleListener(
                        new BinaryLogClient.AbstractLifecycleListener() {
                            @Override
                            public void onConnect(BinaryLogClient client) {
                                try {
                                    sourceFetchContext.getConnection().close();
                                    log.info(
                                            "Binlog client connected, closed idle jdbc connection.");
                                } catch (SQLException e) {
                                    throw new RuntimeException(e);
                                }
                            }
                        });

        mySqlStreamingChangeEventSource.execute(
                changeEventSourceContext,
                sourceFetchContext.getPartition(),
                sourceFetchContext.getOffsetContext());
        taskRunning = false;
    }

    @Override
    public boolean isRunning() {
        return taskRunning;
    }

    @Override
    public void shutdown() {
        taskRunning = false;
    }

    @Override
    public SourceSplitBase getSplit() {
        return split;
    }

    static boolean shouldFilterByTimestamp(StartupMode startupMode, Offset startupOffset) {
        return startupMode == StartupMode.TIMESTAMP
                && startupOffset instanceof BinlogOffset
                && ((BinlogOffset) startupOffset).isTimestampOffset();
    }

    static boolean shouldFilterByTimestamp(StartupConfig startupConfig, IncrementalSplit split) {
        return MySqlSourceFetchTaskContext.buildTimestampStartupPlan(startupConfig, split)
                .isUseGlobalRawTimestampFilter();
    }

    static boolean hasReachedStopOffset(
            BinlogOffset currentOffset, Offset stopOffset, boolean fileBasedTimestampSeek) {
        if (currentOffset == null || stopOffset == null) {
            return false;
        }
        if (fileBasedTimestampSeek && stopOffset instanceof BinlogOffset) {
            BinlogOffset stopBinlog = (BinlogOffset) stopOffset;
            if (!currentOffset.isNeverStop()
                    && !stopBinlog.isNeverStop()
                    && !currentOffset.isTimestampOffset()
                    && !stopBinlog.isTimestampOffset()
                    && !BinlogOffset.INITIAL_OFFSET.equals(currentOffset)
                    && !BinlogOffset.INITIAL_OFFSET.equals(stopBinlog)) {
                long curServerId = currentOffset.getServerId();
                long stopServerId = stopBinlog.getServerId();
                boolean compatibleServer =
                        curServerId == 0L || stopServerId == 0L || curServerId == stopServerId;
                String curFile = currentOffset.getFilename();
                String stopFile = stopBinlog.getFilename();
                if (compatibleServer
                        && curFile != null
                        && !curFile.isEmpty()
                        && stopFile != null
                        && !stopFile.isEmpty()) {
                    int fileCompare = curFile.compareToIgnoreCase(stopFile);
                    if (fileCompare != 0) {
                        return fileCompare > 0;
                    }
                    return currentOffset.getPosition() >= stopBinlog.getPosition();
                }
            }
        }
        return currentOffset.isAtOrAfter(stopOffset);
    }

    static boolean isGtidOrRotateMetadataEvent(Event event) {
        if (event == null || event.getHeader() == null) {
            return false;
        }
        EventType eventType = event.getHeader().getEventType();
        return eventType == EventType.ROTATE
                || eventType == EventType.PREVIOUS_GTIDS
                || eventType == EventType.GTID;
    }

    private static QueryEventData unwrapQueryEventData(Event event) {
        if (event == null
                || event.getHeader() == null
                || event.getHeader().getEventType() != EventType.QUERY) {
            return null;
        }
        EventData data = event.getData();
        if (data instanceof EventDeserializer.EventDataWrapper) {
            data = ((EventDeserializer.EventDataWrapper) data).getInternal();
        }
        return data instanceof QueryEventData ? (QueryEventData) data : null;
    }

    private static boolean isCommitQueryEvent(Event event) {
        QueryEventData queryData = unwrapQueryEventData(event);
        String sql = queryData == null ? null : queryData.getSql();
        return sql != null && "COMMIT".equalsIgnoreCase(sql.trim());
    }

    private static boolean isBeginQueryEvent(Event event) {
        QueryEventData queryData = unwrapQueryEventData(event);
        String sql = queryData == null ? null : queryData.getSql();
        return sql != null && "BEGIN".equalsIgnoreCase(sql.trim());
    }

    private static String extractCurrentGtid(
            SchemaChangeEvent schemaChangeEvent, MySqlOffsetContext offsetContext) {
        Struct source = schemaChangeEvent != null ? schemaChangeEvent.getSource() : null;
        if (source == null && offsetContext != null) {
            source = offsetContext.getSourceInfo();
        }
        if (source == null || source.schema() == null || source.schema().field("gtid") == null) {
            return null;
        }
        String gtid = source.getString("gtid");
        return gtid == null || gtid.isEmpty() ? null : gtid;
    }

    /**
     * A wrapped task to read all binlog for table and also supports read bounded (from lowWatermark
     * to highWatermark) binlog.
     */
    public static class MySqlBinlogSplitReadTask extends MySqlStreamingChangeEventSource {

        private static final Logger LOG = LoggerFactory.getLogger(MySqlBinlogSplitReadTask.class);
        private final IncrementalSplit binlogSplit;
        private final MySqlOffsetContext offsetContext;
        private final JdbcSourceEventDispatcher<MySqlPartition> dispatcher;
        private final ErrorHandler errorHandler;
        private ChangeEventSourceContext context;
        private long eventCount = 0;
        private long lastLogTime = System.currentTimeMillis();
        private static final long LOG_INTERVAL_MS = 10000;
        private BinlogOffset lastLoggedOffset = null;

        public MySqlBinlogSplitReadTask(
                MySqlConnectorConfig connectorConfig,
                MySqlOffsetContext offsetContext,
                MySqlConnection connection,
                JdbcSourceEventDispatcher<MySqlPartition> dispatcher,
                ErrorHandler errorHandler,
                MySqlTaskContext taskContext,
                MySqlStreamingChangeEventSourceMetrics metrics,
                IncrementalSplit binlogSplit) {
            super(
                    connectorConfig,
                    connection,
                    dispatcher,
                    errorHandler,
                    Clock.SYSTEM,
                    taskContext,
                    metrics);
            this.binlogSplit = binlogSplit;
            this.dispatcher = dispatcher;
            this.offsetContext = offsetContext;
            this.errorHandler = errorHandler;
        }

        @Override
        public void execute(
                ChangeEventSourceContext context,
                MySqlPartition partition,
                MySqlOffsetContext offsetContext)
                throws InterruptedException {
            this.context = context;
            super.execute(context, partition, this.offsetContext);
        }

        @Override
        protected void handleEvent(
                MySqlPartition partition, MySqlOffsetContext offsetContext, Event event) {
            super.handleEvent(partition, offsetContext, event);
            eventCount++;
            logBinlogProgress(offsetContext);
            // check do we need to stop for fetch binlog for snapshot split.
            if (isBoundedRead()) {
                final BinlogOffset currentBinlogOffset =
                        getBinlogPosition(offsetContext.getOffset());
                // reach the high watermark, the binlog fetcher should be finished
                if (currentBinlogOffset.isAtOrAfter(binlogSplit.getStopOffset())) {
                    // send binlog end event
                    try {
                        dispatcher.dispatchWatermarkEvent(
                                partition.getSourcePartition(),
                                binlogSplit,
                                currentBinlogOffset,
                                WatermarkKind.END);
                    } catch (InterruptedException e) {
                        LOG.error("Send signal event error.", e);
                        errorHandler.setProducerThrowable(
                                new DebeziumException("Error processing binlog signal event", e));
                    }
                    // tell fetcher the binlog task finished
                    ((MySqlSnapshotFetchTask.SnapshotBinlogSplitChangeEventSourceContext) context)
                            .finished();
                }
            }
        }

        private void logBinlogProgress(MySqlOffsetContext offsetContext) {
            long currentTime = System.currentTimeMillis();
            if (currentTime - lastLogTime >= LOG_INTERVAL_MS) {
                BinlogOffset currentOffset = getBinlogPosition(offsetContext.getOffset());
                if (lastLoggedOffset == null
                        || !currentOffset.getFilename().equals(lastLoggedOffset.getFilename())
                        || currentOffset.getPosition() != lastLoggedOffset.getPosition()) {
                    LOG.info(
                            "MySQL CDC binlog progress - file: {}, position: {}, events processed: {}",
                            currentOffset.getFilename(),
                            currentOffset.getPosition(),
                            eventCount);
                    lastLoggedOffset = currentOffset;
                }
                lastLogTime = currentTime;
            }
        }

        private boolean isBoundedRead() {
            return !NO_STOPPING_OFFSET.equals(binlogSplit.getStopOffset());
        }

        public static BinlogOffset getBinlogPosition(Map<String, ?> offset) {
            Map<String, String> offsetStrMap = new HashMap<>();
            for (Map.Entry<String, ?> entry : offset.entrySet()) {
                offsetStrMap.put(
                        entry.getKey(),
                        entry.getValue() == null ? null : entry.getValue().toString());
            }
            return new BinlogOffset(offsetStrMap);
        }
    }

    class TimestampFilterMySqlStreamingChangeEventSource extends MySqlStreamingChangeEventSource {

        private final Long targetTimestamp;
        private boolean reachedTargetTimestamp;
        private long logTimestamp;
        private boolean loggedWaitingMessage;
        private final long LOG_INTERVAL_MS = 10000;
        private long eventCount = 0;
        private long lastLogTime = System.currentTimeMillis();
        private BinlogOffset lastLoggedOffset = null;

        public TimestampFilterMySqlStreamingChangeEventSource(
                MySqlConnectorConfig connectorConfig,
                MySqlConnection connection,
                JdbcSourceEventDispatcher<MySqlPartition> dispatcher,
                ErrorHandler errorHandler,
                Clock clock,
                MySqlTaskContext taskContext,
                MySqlStreamingChangeEventSourceMetrics metrics,
                Long targetTimestamp) {
            super(
                    connectorConfig,
                    connection,
                    dispatcher,
                    errorHandler,
                    clock,
                    taskContext,
                    metrics);
            this.targetTimestamp = targetTimestamp;
        }

        @Override
        protected boolean shouldDispatchHeartbeat(Event event) {
            if (targetTimestamp == null || targetTimestamp == 0) {
                return true;
            }
            if (!reachedTargetTimestamp
                    && event != null
                    && event.getHeader() != null
                    && !isGtidOrRotateMetadataEvent(event)) {
                reachedTargetTimestamp = event.getHeader().getTimestamp() >= targetTimestamp;
            }
            return reachedTargetTimestamp;
        }

        @Override
        protected void handleEvent(
                MySqlPartition partition, MySqlOffsetContext offsetContext, Event event) {
            if (event == null) {
                super.handleEvent(partition, offsetContext, event);
                return;
            }

            eventCount++;
            logBinlogProgress(offsetContext);

            long eventTs = event.getHeader().getTimestamp();
            if (eventTs == 0
                    || targetTimestamp == null
                    || targetTimestamp == 0
                    || isGtidOrRotateMetadataEvent(event)) {
                super.handleEvent(partition, offsetContext, event);
                return;
            }
            boolean shouldSkip = eventTs < targetTimestamp;
            if (shouldSkip) {
                if (!loggedWaitingMessage) {
                    log.info(
                            "skip binlog, currentTime:{}, filterTime:{}", eventTs, targetTimestamp);
                    loggedWaitingMessage = true;
                    logTimestamp = eventTs;
                }
                if (eventTs - logTimestamp >= LOG_INTERVAL_MS) {
                    loggedWaitingMessage = false;
                }
                updateOffsetPosition(offsetContext, event);
                return;
            }

            super.handleEvent(partition, offsetContext, event);
        }

        private void logBinlogProgress(MySqlOffsetContext offsetContext) {
            long currentTime = System.currentTimeMillis();
            if (currentTime - lastLogTime >= LOG_INTERVAL_MS) {
                BinlogOffset currentOffset =
                        MySqlBinlogSplitReadTask.getBinlogPosition(offsetContext.getOffset());
                if (lastLoggedOffset == null
                        || !currentOffset.getFilename().equals(lastLoggedOffset.getFilename())
                        || currentOffset.getPosition() != lastLoggedOffset.getPosition()) {
                    log.info(
                            "MySQL CDC binlog progress - file: {}, position: {}, events processed: {}",
                            currentOffset.getFilename(),
                            currentOffset.getPosition(),
                            eventCount);
                    lastLoggedOffset = currentOffset;
                }
                lastLogTime = currentTime;
            }
        }

        private void updateOffsetPosition(MySqlOffsetContext offsetContext, Event event) {
            EventHeader eventHeader = event.getHeader();
            try {
                if (eventHeader instanceof EventHeaderV4) {
                    EventHeaderV4 headerV4 = (EventHeaderV4) eventHeader;
                    offsetContext.setEventPosition(
                            headerV4.getPosition(), headerV4.getEventLength());
                }
                offsetContext.setBinlogServerId(eventHeader.getServerId());
                if (eventHeader.getEventType() == EventType.XID || isCommitQueryEvent(event)) {
                    offsetContext.commitTransaction();
                } else if (isBeginQueryEvent(event)) {
                    offsetContext.startNextTransaction();
                    QueryEventData queryData = unwrapQueryEventData(event);
                    if (queryData != null) {
                        offsetContext.setBinlogThread(queryData.getThreadId());
                    }
                    offsetContext.completeEvent();
                } else {
                    offsetContext.completeEvent();
                }
            } catch (Exception e) {
                log.warn("Failed to update offset for skipped event: {}", e.getMessage());
            }
        }
    }

    /**
     * Streaming source used when a split mixes tables restored from concrete offsets with tables
     * that still require timestamp-based startup filtering. Raw protocol events (GTID, BEGIN,
     * TABLE_MAP, XID) flow normally through Debezium, and timestamp filtering is applied only to
     * tables with pending startup timestamps.
     */
    private static class PerTableTimestampFilterMySqlStreamingChangeEventSource
            extends MySqlStreamingChangeEventSource {

        private final MySqlSourceFetchTaskContext.TimestampStartupPlan startupPlan;

        public PerTableTimestampFilterMySqlStreamingChangeEventSource(
                MySqlConnectorConfig connectorConfig,
                MySqlConnection connection,
                JdbcSourceEventDispatcher<MySqlPartition> dispatcher,
                ErrorHandler errorHandler,
                Clock clock,
                MySqlTaskContext taskContext,
                MySqlStreamingChangeEventSourceMetrics metrics,
                MySqlSourceFetchTaskContext.TimestampStartupPlan startupPlan) {
            super(
                    connectorConfig,
                    connection,
                    dispatcher,
                    errorHandler,
                    clock,
                    taskContext,
                    metrics);
            this.startupPlan = startupPlan;
        }

        @Override
        protected boolean shouldSkipRowEvent(TableId tableId, long eventTimestampMillis) {
            return startupPlan.shouldSkipRowEvent(tableId, eventTimestampMillis);
        }

        @Override
        protected boolean shouldSkipSchemaChangeEvent(
                SchemaChangeEvent schemaChangeEvent,
                EventHeader eventHeader,
                MySqlOffsetContext offsetContext) {
            return startupPlan.shouldSkipSchemaChangeEvent(
                    schemaChangeEvent,
                    eventHeader,
                    MySqlBinlogSplitReadTask.getBinlogPosition(offsetContext.getOffset()),
                    extractCurrentGtid(schemaChangeEvent, offsetContext));
        }
    }

    /**
     * A bounded MySQL streaming change event source that stops at a specific offset. Used when
     * stop.mode = "specific" is configured.
     */
    class BoundedMySqlStreamingChangeEventSource extends MySqlStreamingChangeEventSource {

        private final IncrementalSplit binlogSplit;
        private final JdbcSourceEventDispatcher<MySqlPartition> dispatcher;
        private final ErrorHandler errorHandler;
        private final Long targetTimestamp;
        private boolean reachedTargetTimestamp;
        private final MySqlSourceFetchTaskContext.TimestampStartupPlan perTableStartupPlan;
        private final boolean fileBasedTimestampSeek;
        private BoundedBinlogChangeEventSourceContext boundedContext;
        private long eventCount = 0;
        private long lastLogTime = System.currentTimeMillis();
        private static final long LOG_INTERVAL_MS = 10000;
        private BinlogOffset lastLoggedOffset = null;
        private boolean loggedWaitingMessage;
        private long logTimestamp;

        public BoundedMySqlStreamingChangeEventSource(
                MySqlConnectorConfig connectorConfig,
                MySqlConnection connection,
                JdbcSourceEventDispatcher<MySqlPartition> dispatcher,
                ErrorHandler errorHandler,
                Clock clock,
                MySqlTaskContext taskContext,
                MySqlStreamingChangeEventSourceMetrics metrics,
                IncrementalSplit binlogSplit,
                Long targetTimestamp,
                MySqlSourceFetchTaskContext.TimestampStartupPlan perTableStartupPlan,
                boolean fileBasedTimestampSeek) {
            super(
                    connectorConfig,
                    connection,
                    dispatcher,
                    errorHandler,
                    clock,
                    taskContext,
                    metrics);
            this.binlogSplit = binlogSplit;
            this.dispatcher = dispatcher;
            this.errorHandler = errorHandler;
            this.targetTimestamp = targetTimestamp;
            this.perTableStartupPlan = perTableStartupPlan;
            this.fileBasedTimestampSeek = fileBasedTimestampSeek;
        }

        @Override
        protected boolean shouldDispatchHeartbeat(Event event) {
            if (targetTimestamp == null || targetTimestamp == 0) {
                return true;
            }
            if (!reachedTargetTimestamp
                    && event != null
                    && event.getHeader() != null
                    && !isGtidOrRotateMetadataEvent(event)) {
                reachedTargetTimestamp = event.getHeader().getTimestamp() >= targetTimestamp;
            }
            return reachedTargetTimestamp;
        }

        @Override
        protected boolean shouldSkipRowEvent(TableId tableId, long eventTimestampMillis) {
            return perTableStartupPlan != null
                    && perTableStartupPlan.shouldSkipRowEvent(tableId, eventTimestampMillis);
        }

        @Override
        protected boolean shouldSkipSchemaChangeEvent(
                SchemaChangeEvent schemaChangeEvent,
                EventHeader eventHeader,
                MySqlOffsetContext offsetContext) {
            return perTableStartupPlan != null
                    && perTableStartupPlan.shouldSkipSchemaChangeEvent(
                            schemaChangeEvent,
                            eventHeader,
                            MySqlBinlogSplitReadTask.getBinlogPosition(offsetContext.getOffset()),
                            extractCurrentGtid(schemaChangeEvent, offsetContext));
        }

        @Override
        protected void handleEvent(
                MySqlPartition partition, MySqlOffsetContext offsetContext, Event event) {
            try {
                if (shouldSkipByTimestamp(offsetContext, event)) {
                    return;
                }
                super.handleEvent(partition, offsetContext, event);
            } finally {
                eventCount++;
                logBinlogProgress(offsetContext);
                checkStopOffset(partition, offsetContext);
            }
        }

        private boolean shouldSkipByTimestamp(MySqlOffsetContext offsetContext, Event event) {
            if (event == null
                    || targetTimestamp == null
                    || targetTimestamp == 0
                    || isGtidOrRotateMetadataEvent(event)) {
                return false;
            }
            long eventTs = event.getHeader().getTimestamp();
            if (eventTs == 0) {
                return false;
            }
            boolean shouldSkip = eventTs < targetTimestamp;
            if (shouldSkip) {
                if (!loggedWaitingMessage) {
                    log.info(
                            "skip binlog, currentTime:{}, filterTime:{}", eventTs, targetTimestamp);
                    loggedWaitingMessage = true;
                    logTimestamp = eventTs;
                }
                if (eventTs - logTimestamp >= LOG_INTERVAL_MS) {
                    loggedWaitingMessage = false;
                }
                updateOffsetPosition(offsetContext, event);
            }
            return shouldSkip;
        }

        private void updateOffsetPosition(MySqlOffsetContext offsetContext, Event event) {
            EventHeader eventHeader = event.getHeader();
            try {
                if (eventHeader instanceof EventHeaderV4) {
                    EventHeaderV4 headerV4 = (EventHeaderV4) eventHeader;
                    offsetContext.setEventPosition(
                            headerV4.getPosition(), headerV4.getEventLength());
                }
                offsetContext.setBinlogServerId(eventHeader.getServerId());
                if (eventHeader.getEventType() == EventType.XID || isCommitQueryEvent(event)) {
                    offsetContext.commitTransaction();
                } else if (isBeginQueryEvent(event)) {
                    offsetContext.startNextTransaction();
                    QueryEventData queryData = unwrapQueryEventData(event);
                    if (queryData != null) {
                        offsetContext.setBinlogThread(queryData.getThreadId());
                    }
                    offsetContext.completeEvent();
                } else {
                    offsetContext.completeEvent();
                }
            } catch (Exception e) {
                log.warn("Failed to update offset for skipped event: {}", e.getMessage());
            }
        }

        private void logBinlogProgress(MySqlOffsetContext offsetContext) {
            long currentTime = System.currentTimeMillis();
            if (currentTime - lastLogTime >= LOG_INTERVAL_MS) {
                BinlogOffset currentOffset =
                        MySqlBinlogSplitReadTask.getBinlogPosition(offsetContext.getOffset());
                if (lastLoggedOffset == null
                        || !currentOffset.getFilename().equals(lastLoggedOffset.getFilename())
                        || currentOffset.getPosition() != lastLoggedOffset.getPosition()) {
                    log.info(
                            "MySQL CDC binlog progress - file: {}, position: {}, events processed: {}",
                            currentOffset.getFilename(),
                            currentOffset.getPosition(),
                            eventCount);
                    lastLoggedOffset = currentOffset;
                }
                lastLogTime = currentTime;
            }
        }

        private void checkStopOffset(MySqlPartition partition, MySqlOffsetContext offsetContext) {
            final BinlogOffset currentBinlogOffset =
                    MySqlBinlogSplitReadTask.getBinlogPosition(offsetContext.getOffset());

            if (hasReachedStopOffset(
                    currentBinlogOffset, binlogSplit.getStopOffset(), fileBasedTimestampSeek)) {
                log.info(
                        "Reached stop offset {} at current position {}. Stopping binlog reader.",
                        binlogSplit.getStopOffset(),
                        currentBinlogOffset);

                // Send end watermark event
                try {
                    dispatcher.dispatchWatermarkEvent(
                            partition.getSourcePartition(),
                            binlogSplit,
                            currentBinlogOffset,
                            WatermarkKind.END);
                } catch (InterruptedException e) {
                    log.error("Error sending binlog end watermark event", e);
                    errorHandler.setProducerThrowable(
                            new DebeziumException("Error processing binlog end event", e));
                }

                // Stop the task
                if (boundedContext != null) {
                    boundedContext.finished();
                }
            }
        }

        @Override
        public void execute(
                ChangeEventSourceContext context,
                MySqlPartition partition,
                MySqlOffsetContext offsetContext)
                throws InterruptedException {
            // Wrap the context to allow stopping
            this.boundedContext = new BoundedBinlogChangeEventSourceContext(context);
            super.execute(boundedContext, partition, offsetContext);
        }
    }

    /** A context wrapper that allows stopping the binlog reader. */
    private class BoundedBinlogChangeEventSourceContext
            implements ChangeEventSource.ChangeEventSourceContext {

        private final ChangeEventSource.ChangeEventSourceContext delegate;
        private volatile boolean running = true;

        public BoundedBinlogChangeEventSourceContext(
                ChangeEventSource.ChangeEventSourceContext delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean isRunning() {
            return running && delegate.isRunning();
        }

        public void finished() {
            running = false;
        }
    }

    private class BinlogSplitChangeEventSourceContext
            implements ChangeEventSource.ChangeEventSourceContext {
        @Override
        public boolean isRunning() {
            return taskRunning;
        }
    }
}
