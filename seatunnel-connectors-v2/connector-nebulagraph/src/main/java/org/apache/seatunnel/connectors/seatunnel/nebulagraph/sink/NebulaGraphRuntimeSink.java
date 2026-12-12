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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Optional;

/** Provides an abort-aware writer while keeping the released concrete sink and writer APIs. */
final class NebulaGraphRuntimeSink implements SeaTunnelSink<SeaTunnelRow, Void, Void, Void> {

    private static final long serialVersionUID = 1L;
    private final NebulaGraphSink sink;

    NebulaGraphRuntimeSink(NebulaGraphSink sink) {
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
