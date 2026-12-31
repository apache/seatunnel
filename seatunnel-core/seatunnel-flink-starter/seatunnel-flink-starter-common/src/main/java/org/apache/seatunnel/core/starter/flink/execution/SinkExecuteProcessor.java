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

package org.apache.seatunnel.core.starter.flink.execution;

import org.apache.seatunnel.shade.com.typesafe.config.Config;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.sink.DirtyRecordCollector;
import org.apache.seatunnel.api.sink.NoOpDirtyRecordCollector;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.translation.flink.schema.SchemaEvolutionStreamUtils;
import org.apache.seatunnel.translation.flink.schema.SchemaOperator;
import org.apache.seatunnel.translation.flink.sink.FlinkSink;
import org.apache.seatunnel.translation.flink.sink.RecoveryAwareSink;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSink;

import java.net.URL;
import java.util.List;

import static org.apache.seatunnel.common.constants.JobMode.STREAMING;

/** Sink execute processor for Flink 1.15. */
public class SinkExecuteProcessor extends AbstractSinkExecuteProcessor {

    protected SinkExecuteProcessor(
            List<URL> jarPaths,
            Config envConfig,
            List<? extends Config> pluginConfigs,
            JobContext jobContext) {
        super(jarPaths, envConfig, pluginConfigs, jobContext);
    }

    @Override
    protected DataStreamSink<SeaTunnelRow> createVersionSpecificDataStreamSink(
            DataStreamTableInfo stream, SeaTunnelSink sink, int parallelism, Config sinkConfig) {
        return createVersionSpecificDataStreamSink(
                stream, sink, parallelism, sinkConfig, NoOpDirtyRecordCollector.INSTANCE);
    }

    @Override
    protected DataStreamSink<SeaTunnelRow> createVersionSpecificDataStreamSink(
            DataStreamTableInfo stream,
            SeaTunnelSink sink,
            int parallelism,
            Config sinkConfig,
            DirtyRecordCollector dirtyCollector) {
        boolean isStreaming =
                envConfig.hasPath("job.mode")
                        && STREAMING.toString().equalsIgnoreCase(envConfig.getString("job.mode"));
        DataStream<SeaTunnelRow> ds = stream.getDataStream();
        boolean schemaEvolutionRouting =
                SchemaEvolutionRouting.isRequired(isStreaming, stream, sink);
        if (schemaEvolutionRouting) {
            ds =
                    SchemaEvolutionStreamUtils.routeSchemaChanges(
                                    ds,
                                    parallelism,
                                    stream.getCatalogTables(),
                                    SchemaOperator.resolveBufferMaxRecords(sinkConfig, envConfig),
                                    SchemaOperator.resolveBufferMaxBytes(sinkConfig, envConfig))
                            .forward();
        }
        DataStreamSink<SeaTunnelRow> dataStreamSink =
                ds.sinkTo(
                                RecoveryAwareSink.wrap(
                                        new FlinkSink<>(
                                                sink,
                                                stream.getCatalogTables(),
                                                parallelism,
                                                dirtyCollector)))
                        .name(String.format("%s-Sink", sink.getPluginName()));
        if (schemaEvolutionRouting) {
            dataStreamSink.setParallelism(parallelism);
        }
        return dataStreamSink;
    }
}
