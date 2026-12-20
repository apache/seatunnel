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
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.reader.IncrementalSourceRecordEmitter;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.SourceSplitStateBase;
import org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlIncrementalSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordEmitter;

import org.apache.kafka.connect.source.SourceRecord;

import java.util.List;

/** Keeps the binlog replay boundary stable across retries of the same serialized source. */
final class MySqlSnapshotReplaySource<T> extends MySqlIncrementalSource<T> {
    private static final long serialVersionUID = 1L;

    static final Option<Boolean> REPLAY_FROM_START =
            Options.key("snapshot.replay-from-start")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Replay changes from source initialization after an initial snapshot, including retries. Requires an idempotent sink that handles deletes.");

    private final Offset replayStart;

    MySqlSnapshotReplaySource(ReadonlyConfig options, List<CatalogTable> tables) {
        super(options, tables);
        // Readers can be rebuilt before any checkpoint exists. Capture this once on the source.
        replayStart = offsetFactory.latest();
    }

    static boolean enabled(ReadonlyConfig config) {
        if (!config.get(REPLAY_FROM_START)) {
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
