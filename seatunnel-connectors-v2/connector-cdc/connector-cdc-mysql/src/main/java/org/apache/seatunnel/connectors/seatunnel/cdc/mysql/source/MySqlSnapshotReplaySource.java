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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.connectors.cdc.base.config.SourceConfig;
import org.apache.seatunnel.connectors.cdc.base.option.SourceOptions;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.option.StopMode;
import org.apache.seatunnel.connectors.cdc.base.source.reader.IncrementalSourceRecordEmitter;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.SourceSplitStateBase;
import org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlIncrementalSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordEmitter;

import org.apache.kafka.connect.source.SourceRecord;

import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Replays snapshot changes from plan creation or an explicit position shared across plans. */
@Slf4j
final class MySqlSnapshotReplaySource<T> extends MySqlIncrementalSource<T> {
    private static final long serialVersionUID = 1L;

    static final Option<Boolean> REPLAY_FROM_START =
            Options.key("snapshot.replay-from-start")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Replay changes from source initialization after an initial snapshot, including retries. Requires an idempotent sink that handles deletes.");

    static final Option<String> REPLAY_START_OFFSET =
            Options.key("snapshot.replay-start-offset")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Binlog file:position captured before the first snapshot. Reuse it when rebuilding the source with snapshot.replay-from-start enabled.");

    private final BinlogOffset replayStart;

    MySqlSnapshotReplaySource(ReadonlyConfig options, List<CatalogTable> tables) {
        super(options, tables);
        // Readers can be rebuilt before any checkpoint exists. Capture this once on the source.
        replayStart = replayStart(options, (BinlogOffset) offsetFactory.latest());
        log.info(
                "MySQL CDC snapshot replay boundary: {}={}:{}",
                REPLAY_START_OFFSET.key(),
                replayStart.getFilename(),
                replayStart.getPosition());
    }

    /**
     * A fresh submission has no reader state from which to recover earlier non-transactional
     * writes.
     */
    static BinlogOffset replayStart(ReadonlyConfig options, BinlogOffset current) {
        String value = options.get(REPLAY_START_OFFSET);
        if (value == null) {
            return current;
        }
        // Reject a future file now. It could appear during the snapshot and silently skip deletes.
        String latestFile = current.getFilename();
        int suffix = latestFile.lastIndexOf('.') + 1;
        String prefix = latestFile.substring(0, suffix);
        Matcher match = Pattern.compile(Pattern.quote(prefix) + "([0-9]+):([0-9]+)").matcher(value);
        if (suffix == 0 || !match.matches()) {
            throw new IllegalArgumentException(
                    REPLAY_START_OFFSET.key()
                            + " requires a binlog file:position from the current log sequence");
        }
        try {
            long fileNumber = Long.parseLong(match.group(1));
            long latestNumber = Long.parseLong(latestFile.substring(suffix));
            long position = Long.parseLong(match.group(2));
            if (position < 4
                    || fileNumber > latestNumber
                    || (fileNumber == latestNumber && position > current.getPosition())) {
                throw new IllegalArgumentException(
                        REPLAY_START_OFFSET.key()
                                + " must identify an existing binlog position at or after byte 4");
            }
            return new BinlogOffset(prefix + match.group(1), position);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    REPLAY_START_OFFSET.key() + " file number or position is out of range", e);
        }
    }

    static boolean enabled(ReadonlyConfig config) {
        if (!config.get(REPLAY_FROM_START)) {
            if (config.getOptional(REPLAY_START_OFFSET).isPresent()) {
                throw new IllegalArgumentException(
                        REPLAY_START_OFFSET.key() + " requires snapshot.replay-from-start=true");
            }
            return false;
        }
        if (config.get(MySqlIncrementalSourceOptions.STARTUP_MODE) != StartupMode.INITIAL
                || config.get(MySqlIncrementalSourceOptions.STOP_MODE) != StopMode.NEVER
                || config.get(SourceOptions.EXACTLY_ONCE)
                || config.get(SourceOptions.SCHEMA_CHANGES_ENABLED)) {
            throw new IllegalArgumentException(
                    "snapshot.replay-from-start requires startup.mode=initial, stop.mode=never, exactly_once=false and schema-changes.enabled=false");
        }
        return true;
    }

    @Override
    protected RecordEmitter<SourceRecords, T, SourceSplitStateBase> createRecordEmitter(
            SourceConfig config, SourceReader.Context readerContext) {
        return new IncrementalSourceRecordEmitter<T>(
                deserializationSchema, offsetFactory, readerContext) {
            @Override
            protected void processElement(
                    SourceRecord element, Collector<T> output, SourceSplitStateBase state)
                    throws Exception {
                // The at-least-once assigner starts at the minimum reported low watermark.
                // Preserve the actual high watermark and all incremental checkpoint positions.
                if (state.isSnapshotSplitState() && WatermarkEvent.isLowWatermarkEvent(element)) {
                    state.asSnapshotSplitState().setLowWatermark(replayStart);
                } else {
                    super.processElement(element, output, state);
                }
            }
        };
    }
}
