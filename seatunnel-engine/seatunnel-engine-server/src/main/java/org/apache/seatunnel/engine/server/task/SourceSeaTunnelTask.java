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

package org.apache.seatunnel.engine.server.task;

import org.apache.seatunnel.api.cdc.CdcReaderProgressReport;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.SupportCdcProgress;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.core.starter.flowcontrol.FlowControlStrategy;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.server.dag.physical.config.SourceConfig;
import org.apache.seatunnel.engine.server.dag.physical.flow.PhysicalExecutionFlow;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.observability.cdc.CdcProgressOwner;
import org.apache.seatunnel.engine.server.observability.cdc.CdcProgressReportSource;
import org.apache.seatunnel.engine.server.task.flow.SourceFlowLifeCycle;
import org.apache.seatunnel.engine.server.task.record.Barrier;

import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.Logger;
import lombok.Getter;
import lombok.NonNull;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.apache.seatunnel.api.options.EnvCommonOptions.SINK_FLUSH_INTERVAL;

public class SourceSeaTunnelTask<T, SplitT extends SourceSplit> extends SeaTunnelTask
        implements CdcProgressReportSource<CdcReaderProgressReport> {

    private static final ILogger LOGGER = Logger.getLogger(SourceSeaTunnelTask.class);

    private transient SeaTunnelSourceCollector<T> collector;

    private transient Object checkpointLock;
    // Recreated in init for each execution attempt. Sequence numbers order reports within it.
    private transient AtomicLong cdcProgressSequence;
    // Publishes the reader flow to the worker sampler after the source flow is selected.
    private transient volatile SourceFlowLifeCycle<T, SplitT> cdcProgressFlow;
    @Getter private transient Serializer<SplitT> splitSerializer;
    private final Map<String, Object> envOption;
    private final PhysicalExecutionFlow<SourceAction, SourceConfig> sourceFlow;

    public SourceSeaTunnelTask(
            long jobID,
            TaskLocation taskID,
            int indexID,
            PhysicalExecutionFlow<SourceAction, SourceConfig> executionFlow,
            Map<String, Object> envOption) {
        super(jobID, taskID, indexID, executionFlow, envOption);
        this.sourceFlow = executionFlow;
        this.envOption = envOption;
    }

    @Override
    public void init() throws Exception {
        super.init();
        this.checkpointLock = new Object();
        this.cdcProgressSequence = new AtomicLong();
        this.splitSerializer = sourceFlow.getAction().getSource().getSplitSerializer();

        LOGGER.info("starting seatunnel source task, index " + indexID);
        if (!(startFlowLifeCycle instanceof SourceFlowLifeCycle)) {
            throw new TaskRuntimeException(
                    "SourceSeaTunnelTask only support SourceFlowLifeCycle, but get "
                            + startFlowLifeCycle.getClass().getName());
        } else {
            SeaTunnelDataType sourceProducedType;
            List<TablePath> tablePaths = new ArrayList<>();
            try {
                List<CatalogTable> producedCatalogTables =
                        sourceFlow.getAction().getSource().getProducedCatalogTables();
                sourceProducedType = CatalogTableUtil.convertToDataType(producedCatalogTables);
                tablePaths =
                        producedCatalogTables.stream()
                                .map(CatalogTable::getTableId)
                                .map(TableIdentifier::toTablePath)
                                .collect(Collectors.toList());
            } catch (UnsupportedOperationException e) {
                // TODO remove it when all connector use `getProducedCatalogTables`
                sourceProducedType = sourceFlow.getAction().getSource().getProducedType();
            }
            EngineConfig engineConfig =
                    getExecutionContext()
                            .getTaskExecutionService()
                            .getSeaTunnelConfig()
                            .getEngineConfig();
            this.collector =
                    new SeaTunnelSourceCollector<>(
                            checkpointLock,
                            outputs,
                            this.getMetricsContext(),
                            FlowControlStrategy.fromMap(envOption),
                            sourceProducedType,
                            tablePaths,
                            this,
                            engineConfig,
                            envOption,
                            () ->
                                    ((SourceFlowLifeCycle<T, SplitT>) startFlowLifeCycle)
                                            .signalNoMoreElement());
            ((SourceFlowLifeCycle<T, SplitT>) startFlowLifeCycle).setCollector(collector);
            cdcProgressFlow = (SourceFlowLifeCycle<T, SplitT>) startFlowLifeCycle;
        }
    }

    @Override
    protected SourceFlowLifeCycle<?, ?> createSourceFlowLifeCycle(
            SourceAction<?, ?, ?> sourceAction,
            SourceConfig config,
            CompletableFuture<Void> completableFuture,
            MetricsContext metricsContext) {

        long flushIntervalMs = ReadonlyConfig.fromMap(envOption).get(SINK_FLUSH_INTERVAL);
        if (flushIntervalMs > 0 && flushIntervalMs < 100) {
            LOGGER.warning(
                    String.format(
                            "sink.flush.interval=%dms is too small (< 100ms), "
                                    + "this may cause excessive flush overhead.",
                            flushIntervalMs));
        }
        return new SourceFlowLifeCycle<>(
                sourceAction,
                indexID,
                config.getEnumeratorTask(),
                this,
                taskLocation,
                completableFuture,
                metricsContext,
                flushIntervalMs);
    }

    @Override
    protected void collect() throws Exception {
        ((SourceFlowLifeCycle<T, SplitT>) startFlowLifeCycle).collect();
    }

    @NonNull @Override
    public ProgressState call() throws Exception {
        stateProcess();
        return progress.toState();
    }

    public void receivedSourceSplit(List<SplitT> splits) {
        ((SourceFlowLifeCycle<T, SplitT>) startFlowLifeCycle).receivedSplits(splits);
    }

    /**
     * Returns whether the source metadata identifies an unbounded reader. Missing metadata is
     * treated as unknown, so master-switch restore cannot classify it as an idle-closed reader.
     */
    public boolean isUnboundedSourceTask() {
        SourceAction<?, ?, ?> action = sourceFlow == null ? null : sourceFlow.getAction();
        SeaTunnelSource<?, ?, ?> source = action == null ? null : action.getSource();
        return source != null && Boundedness.UNBOUNDED.equals(source.getBoundedness());
    }

    public void receivedSourceEvent(SourceEvent sourceEvent) {
        ((SourceFlowLifeCycle<T, SplitT>) startFlowLifeCycle).receivedSourceEvent(sourceEvent);
    }

    @Override
    public void triggerBarrier(Barrier barrier) throws Exception {
        SourceFlowLifeCycle<T, SplitT> sourceFlow =
                (SourceFlowLifeCycle<T, SplitT>) startFlowLifeCycle;
        sourceFlow.triggerBarrier(barrier);
    }

    @Override
    public boolean supportsCdcProgress() {
        return sourceFlow != null
                && sourceFlow.getAction() != null
                && sourceFlow.getAction().getSource() instanceof SupportCdcProgress;
    }

    @Override
    public CdcReaderProgressReport getCdcProgressReport() {
        SourceFlowLifeCycle<T, SplitT> flow = cdcProgressFlow;
        return flow == null ? null : flow.getCdcReaderProgress();
    }

    @Override
    public CdcProgressOwner getCdcProgressOwner() {
        return CdcProgressOwner.READER;
    }

    @Override
    public long getCdcProgressSourceVertexId() {
        return sourceFlow.getAction().getId();
    }

    @Override
    public long nextCdcProgressSequence() {
        return cdcProgressSequence.incrementAndGet();
    }
}
