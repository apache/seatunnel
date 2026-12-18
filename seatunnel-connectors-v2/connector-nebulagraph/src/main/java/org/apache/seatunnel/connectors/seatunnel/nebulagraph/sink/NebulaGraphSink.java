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

package org.apache.seatunnel.connectors.seatunnel.nebulagraph.sink;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSimpleSink;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;
import org.apache.seatunnel.connectors.seatunnel.nebulagraph.config.NebulaGraphSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.nebulagraph.config.NebulaGraphSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.nebulagraph.exception.NebulaGraphConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.nebulagraph.exception.NebulaGraphConnectorException;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Optional;

public class NebulaGraphSink extends AbstractSimpleSink<SeaTunnelRow, Void> {

    // Preserve serialized vertex sinks in job plans written by SeaTunnel 3.1.0.
    private static final long serialVersionUID = 5621974284765894184L;

    private final NebulaGraphSinkConfig config;
    private final CatalogTable catalogTable;

    public NebulaGraphSink(NebulaGraphSinkConfig config, CatalogTable catalogTable) {
        this.config = config;
        this.catalogTable = catalogTable;
    }

    @Override
    public String getPluginName() {
        return NebulaGraphSinkOptions.CONNECTOR_IDENTITY;
    }

    /**
     * Rejects streaming edge writes at submission. Batch edge writes overwrite the same directed,
     * ranked key on replay. Vertex sinks retain their existing batch and streaming modes.
     */
    @Override
    public void setJobContext(JobContext jobContext) {
        if (config.writesEdges() && jobContext.getJobMode() == JobMode.STREAMING) {
            throw new NebulaGraphConnectorException(
                    NebulaGraphConnectorErrorCode.INVALID_CONFIG,
                    "NebulaGraph edge writes require BATCH mode.");
        }
    }

    @Override
    public AbstractSinkWriter<SeaTunnelRow, Void> createWriter(SinkWriter.Context context)
            throws IOException {
        return createNebulaWriter();
    }

    NebulaGraphSinkWriter createNebulaWriter() {
        return new NebulaGraphSinkWriter(config, catalogTable.getSeaTunnelRowType());
    }

    @Override
    public Optional<CatalogTable> getWriteCatalogTable() {
        return Optional.of(catalogTable);
    }

    /**
     * New plans wrap the writer so abort can release the client without flushing pending rows.
     * The released sink keeps its concrete writer signature for existing serialized plans, whose
     * writer inherits a final no-op abortPrepare.
     */
    static final class RuntimeSink implements SeaTunnelSink<SeaTunnelRow, Void, Void, Void> {

        private static final long serialVersionUID = 1L;
        private final NebulaGraphSink sink;

        RuntimeSink(NebulaGraphSink sink) {
            this.sink = sink;
        }

        @Override
        public String getPluginName() {
            return sink.getPluginName();
        }

        @Override
        public Optional<CatalogTable> getWriteCatalogTable() {
            return sink.getWriteCatalogTable();
        }

        @Override
        public void setJobContext(JobContext jobContext) {
            sink.setJobContext(jobContext);
        }

        @Override
        public SinkWriter<SeaTunnelRow, Void, Void> createWriter(SinkWriter.Context context) {
            return new Writer(sink.createNebulaWriter());
        }

        static final class Writer implements SinkWriter<SeaTunnelRow, Void, Void> {
            private final NebulaGraphSinkWriter writer;

            Writer(NebulaGraphSinkWriter writer) {
                this.writer = writer;
            }

            @Override
            public void write(SeaTunnelRow row) throws IOException {
                writer.write(row);
            }

            @Override
            public Optional<Void> prepareCommit() {
                return writer.prepareCommit();
            }

            @Override
            public void abortPrepare() {
                try {
                    writer.abort();
                } catch (IOException e) {
                    throw new UncheckedIOException(
                            "Failed to close the NebulaGraph client after abort.", e);
                }
            }

            @Override
            public void close() throws IOException {
                writer.close();
            }
        }
    }
}
