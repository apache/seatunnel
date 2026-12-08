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

package org.apache.seatunnel.translation.flink.source;

import org.apache.seatunnel.shade.com.typesafe.config.Config;

import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.common.metrics.Meter;
import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SupportSchemaEvolution;
import org.apache.seatunnel.api.table.schema.SchemaChangeBehavior;
import org.apache.seatunnel.api.table.schema.SchemaChangePolicy;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.core.starter.flowcontrol.FlowControlGate;
import org.apache.seatunnel.core.starter.flowcontrol.FlowControlStrategy;
import org.apache.seatunnel.translation.flink.schema.SchemaEvolutionControlMessage;

import org.apache.flink.api.connector.source.ReaderOutput;

import lombok.extern.slf4j.Slf4j;

import java.util.HashMap;
import java.util.Map;

/** The implementation of {@link Collector} for flink engine. */
@Slf4j
public class FlinkRowCollector implements Collector<SeaTunnelRow> {

    private static final String SCHEMA_CHANGE_EVENT_TABLE_ID = "__SCHEMA_CHANGE_EVENT__";

    private ReaderOutput<SeaTunnelRow> readerOutput;

    private final FlowControlGate flowControlGate;

    private final Counter sourceReadCount;

    private final Counter sourceReadBytes;

    private final Meter sourceReadQPS;

    private final SupportSchemaEvolution schemaEvolutionSource;

    private final SchemaChangeBehavior schemaChangeBehavior;

    private boolean emptyThisPollNext = true;

    private final Map<String, Integer> schemaChangeCountByTable = new HashMap<>();

    private int maxSameTableSchemaChangesThisPollNext;

    public FlinkRowCollector(Config envConfig, MetricsContext metricsContext) {
        this(envConfig, metricsContext, null);
    }

    public FlinkRowCollector(
            Config envConfig,
            MetricsContext metricsContext,
            SupportSchemaEvolution schemaEvolutionSource) {
        this.flowControlGate = FlowControlGate.create(FlowControlStrategy.fromConfig(envConfig));
        this.sourceReadCount = metricsContext.counter(MetricNames.SOURCE_RECEIVED_COUNT);
        this.sourceReadBytes = metricsContext.counter(MetricNames.SOURCE_RECEIVED_BYTES);
        this.sourceReadQPS = metricsContext.meter(MetricNames.SOURCE_RECEIVED_QPS);
        this.schemaEvolutionSource = schemaEvolutionSource;
        this.schemaChangeBehavior = SchemaChangePolicy.resolveBehavior(schemaEvolutionSource);
    }

    @Override
    public void collect(SeaTunnelRow record) {
        flowControlGate.audit(record);
        try {
            readerOutput.collect(record);
            sourceReadCount.inc();
            sourceReadBytes.inc(record.getBytesSize());
            sourceReadQPS.markEvent();
            emptyThisPollNext = false;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void collect(SchemaChangeEvent event) {
        SeaTunnelRow eventRow = new SeaTunnelRow(0);
        eventRow.setTableId(SCHEMA_CHANGE_EVENT_TABLE_ID);
        HashMap<String, Object> options = new HashMap<>();
        options.put(SchemaEvolutionControlMessage.SCHEMA_CHANGE_EVENT, event);
        eventRow.setOptions(options);
        readerOutput.collect(eventRow);
        if (!willBeDroppedByPolicy(event)) {
            String tableKey = "";
            if (event != null) {
                if (event.tablePath() != null) {
                    tableKey = event.tablePath().toString();
                } else if (event.tableIdentifier() != null) {
                    tableKey = event.tableIdentifier().toTablePath().toString();
                }
            }
            int count = schemaChangeCountByTable.merge(tableKey, 1, Integer::sum);
            if (count > maxSameTableSchemaChangesThisPollNext) {
                maxSameTableSchemaChangesThisPollNext = count;
            }
        }
        emptyThisPollNext = false;
    }

    private boolean willBeDroppedByPolicy(SchemaChangeEvent event) {
        if (event == null
                || schemaEvolutionSource == null
                || !SchemaChangePolicy.isSafeToIgnore(event)) {
            return false;
        }
        if (SchemaChangePolicy.shouldIgnore(schemaChangeBehavior, event)) {
            return true;
        }
        return schemaChangeBehavior == SchemaChangeBehavior.EVOLVE
                && !SchemaChangePolicy.isSupported(event, schemaEvolutionSource.supports());
    }

    @Override
    public Object getCheckpointLock() {
        return this;
    }

    @Override
    public boolean isEmptyThisPollNext() {
        return emptyThisPollNext;
    }

    @Override
    public void resetEmptyThisPollNext() {
        this.emptyThisPollNext = true;
    }

    public boolean hasSchemaChangeThisPollNext() {
        return maxSameTableSchemaChangesThisPollNext > 0;
    }

    public int maxSameTableSchemaChangesThisPollNext() {
        return maxSameTableSchemaChangesThisPollNext;
    }

    public FlinkRowCollector withReaderOutput(ReaderOutput<SeaTunnelRow> readerOutput) {
        this.readerOutput = readerOutput;
        this.schemaChangeCountByTable.clear();
        this.maxSameTableSchemaChangesThisPollNext = 0;
        this.emptyThisPollNext = true;
        return this;
    }
}
