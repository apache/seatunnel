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
package org.apache.seatunnel.connectors.seatunnel.deepset;

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/**
 * Binds an input schema to a single ordered Deepset workspace writer.
 *
 * <p>The creator and restoration hooks do not mutate the provider.
 */
final class DeepsetSink implements SeaTunnelSink<SeaTunnelRow, DeepsetState, Void, Void> {
    private static final long serialVersionUID = 1L;
    static final String NAME = "Deepset";

    private final DeepsetConfig options;
    private final CatalogTable catalog;
    private final DeepsetProjection projection;
    private final String scope;

    DeepsetSink(DeepsetConfig options, CatalogTable catalog) {
        this.options = options;
        this.catalog = catalog;
        this.projection = new DeepsetProjection(options, catalog.getSeaTunnelRowType());
        this.scope = DeepsetConfig.digest(options.scope, catalog.getSeaTunnelRowType().toString());
    }

    @Override
    public String getPluginName() {
        return NAME;
    }

    @Override
    public Optional<CatalogTable> getWriteCatalogTable() {
        return Optional.of(catalog);
    }

    /**
     * Creates a writer for a fresh checkpoint scope.
     *
     * <p>The authenticated workspace lookup runs before the first pending document.
     */
    @Override
    public SinkWriter<SeaTunnelRow, Void, DeepsetState> createWriter(SinkWriter.Context context)
            throws IOException {
        return restoreWriter(context, List.of());
    }

    /**
     * Checks the serialized writer scope before the restored job can open a request.
     *
     * <p>A workspace ID learned by the saved writer will be revalidated before uploading.
     */
    @Override
    public SinkWriter<SeaTunnelRow, Void, DeepsetState> restoreWriter(
            SinkWriter.Context context, List<DeepsetState> states) throws IOException {
        if (context.getNumberOfParallelSubtasks() != 1) {
            throw DeepsetConfig.invalid("parallelism", "Deepset requires sink parallelism 1");
        }
        if (states.size() > 1 || (!states.isEmpty() && !scope.equals(states.get(0).scope))) {
            throw DeepsetConfig.invalid("checkpoint", "invalid or changed Deepset writer scope");
        }
        String workspaceId = states.isEmpty() ? null : states.get(0).workspaceId;
        return new DeepsetWriter(options, projection, scope, workspaceId);
    }

    @Override
    public Optional<Serializer<DeepsetState>> getWriterStateSerializer() {
        return Optional.of(new DefaultSerializer<>());
    }
}
