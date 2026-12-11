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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/**
 * Writes one acknowledged file before accepting the next input document.
 *
 * <p>Checkpoint state identifies the verified workspace and excludes document bodies.
 */
final class DeepsetWriter implements SinkWriter<SeaTunnelRow, Void, DeepsetState> {
    private static final String OPERATION = "write";

    private final DeepsetMode mode;
    private final DeepsetProjection projection;
    private final DeepsetClient client;
    private final String scope;
    private final String expectedWorkspaceId;
    // The task writer establishes workspace ownership once. Checkpoint callbacks can read it.
    private volatile String workspaceId;

    DeepsetWriter(
            DeepsetConfig config,
            DeepsetProjection projection,
            String scope,
            String expectedWorkspaceId)
            throws IOException {
        this.mode = config.mode;
        this.projection = projection;
        this.client = new DeepsetClient(config);
        this.scope = scope;
        this.expectedWorkspaceId = expectedWorkspaceId;
    }

    /**
     * Applies a full document row and checks either an upload receipt or exact existing content.
     *
     * <p>A name conflict in append mode, a nonmatching receipt or ambiguous delivery is surfaced
     * immediately so a checkpoint cannot acknowledge the pending row.
     */
    @Override
    public void write(SeaTunnelRow row) throws IOException {
        RowKind kind = row.getRowKind();
        if (kind != RowKind.INSERT
                && !(kind == RowKind.UPDATE_AFTER && mode == DeepsetMode.OVERWRITE)) {
            throw DeepsetWriteException.failure(
                    OPERATION, "row kind is unsupported for write_mode");
        }
        DeepsetDocument document = projection.document(row, checkWorkspace());
        if (mode == DeepsetMode.OVERWRITE && sameRevision(document, client.findOwned(document))) {
            return;
        }
        if (client.upload(document)) {
            return;
        }
        if (mode == DeepsetMode.APPEND_DEDUP
                && sameRevision(document, client.findOwned(document))) {
            return;
        }
        throw DeepsetWriteException.failure(
                OPERATION, "same-name conflict without proof of the same document revision");
    }

    /**
     * Rejects changes to the bound document schema between row writes.
     *
     * <p>The projection maps field positions and must be validated again for a new schema.
     */
    @Override
    public void applySchemaChange(SchemaChangeEvent event) throws IOException {
        throw DeepsetWriteException.failure(
                OPERATION, "input schema changed during the document scan");
    }

    private String checkWorkspace() throws IOException {
        String known = workspaceId;
        if (known == null) {
            known = client.workspaceId();
            if (expectedWorkspaceId != null && !expectedWorkspaceId.equals(known)) {
                throw DeepsetWriteException.failure("checkpoint", "workspace identity changed");
            }
            workspaceId = known;
        }
        return known;
    }

    private static boolean sameRevision(DeepsetDocument document, JsonNode candidate) {
        return candidate != null
                && document.contents.length == candidate.path("size").longValue()
                && document.fingerprint.equals(
                        candidate.path("meta").path(DeepsetDocument.FINGERPRINT_FIELD).textValue());
    }

    /**
     * Marks the synchronous writes complete without opening a second upload on the barrier.
     *
     * <p>Every successful row already has a provider acknowledgement.
     */
    @Override
    public Optional<Void> prepareCommit() {
        return Optional.empty();
    }

    /**
     * Retains only the writer's workspace binding for checkpoint recovery.
     *
     * <p>The original binding survives a new checkpoint even before the restored writer reads rows.
     */
    @Override
    public List<DeepsetState> snapshotState(long checkpointId) {
        String known = workspaceId;
        return List.of(new DeepsetState(scope, known == null ? expectedWorkspaceId : known));
    }

    /**
     * Leaves already acknowledged provider writes intact if the engine aborts a barrier.
     *
     * <p>The provider does not provide a checkpoint rollback operation.
     */
    @Override
    public void abortPrepare() {}

    /**
     * Releases the client's resources and cancels any in-flight HTTPS call.
     *
     * <p>Shutdown never sends a pending upload.
     */
    @Override
    public void close() {
        client.close();
    }
}
