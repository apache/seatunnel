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

package org.apache.seatunnel.connectors.seatunnel.salesforce.source;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplit;
import org.apache.seatunnel.connectors.seatunnel.salesforce.client.SalesforceStreamingClient;
import org.apache.seatunnel.connectors.seatunnel.salesforce.config.SalesforceCdcConfig;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

/**
 * Emits append-only event envelopes, then checkpoints the corresponding opaque replay ID. Network
 * waits never hold the collector's checkpoint lock.
 */
public final class SalesforceCdcReader implements SourceReader<SeaTunnelRow, SingleSplit> {
    private static final String TABLE_ID = SalesforceCdcSource.EVENTS.toTablePath().getFullName();
    private final SalesforceCdcConfig config;
    private final ObjectMapper mapper = new ObjectMapper();
    private final Object stateLock = new Object();
    /**
     * Only successfully collected events advance this position; prefetched events never do.
     *
     * <p>Emission and position changes use the checkpoint lock followed by the state lock.
     */
    private long replayId;

    private volatile SalesforceStreamingClient client;
    private volatile boolean closed;
    // The first poll can race with restore. Publish the cursor before allowing a subscription.
    private volatile boolean assigned;

    public SalesforceCdcReader(SalesforceCdcConfig config) {
        this.config = config;
        replayId = config.getReplayId();
    }

    /**
     * Allocates the client without authenticating or subscribing before state assignment.
     *
     * <p>A cancellation concurrent with allocation must also release the newly allocated client.
     */
    @Override
    public void open() throws IOException {
        if (closed) {
            return;
        }
        client = new SalesforceStreamingClient(config);
        if (closed) {
            client.close();
        }
    }

    /**
     * Subscribe only after split assignment. Emit each event and its replay position atomically
     * while keeping long polls outside the checkpoint lock.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        if (closed || !assigned) {
            return;
        }
        long position;
        synchronized (stateLock) {
            position = replayId;
        }
        List<JsonNode> events = client.poll(position);
        for (JsonNode event : events) {
            if (closed) {
                return;
            }
            SeaTunnelRow row = decode(event);
            // Downstream operators may reuse or mutate the row synchronously during collect.
            long emittedId = (Long) row.getField(1);
            synchronized (output.getCheckpointLock()) {
                synchronized (stateLock) {
                    output.collect(row);
                    replayId = emittedId;
                }
            }
        }
    }

    /**
     * Keeps JSON types and field presence intact rather than coercing partial updates to rows.
     * GAP/overflow events fail explicitly because they cannot represent a complete change stream.
     */
    private SeaTunnelRow decode(JsonNode message) {
        JsonNode data = message.path("data");
        JsonNode position = data.path("event").path("replayId");
        JsonNode payload = data.path("payload");
        JsonNode header = payload.path("ChangeEventHeader");
        String type = header.path("changeType").asText();
        JsonNode ids = header.path("recordIds");
        if (!config.getChannel().equals(message.path("channel").asText())
                || !position.isIntegralNumber()
                || !position.canConvertToLong()
                || position.longValue() < 0
                || !payload.isObject()
                || !header.isObject()
                || !header.path("entityName").isTextual()
                || header.path("entityName").asText().isEmpty()
                || !ids.isArray()
                || ids.size() == 0) {
            throw new IllegalStateException(
                    "Malformed Salesforce CDC event; replay position was not advanced");
        }
        if (!("CREATE".equals(type)
                || "UPDATE".equals(type)
                || "DELETE".equals(type)
                || "UNDELETE".equals(type))) {
            throw new IllegalStateException(
                    "Unsupported Salesforce CDC change type or GAP/overflow event; reconciliation is required");
        }
        for (JsonNode id : ids) {
            if (!id.isTextual() || id.asText().isEmpty()) {
                throw new IllegalStateException("Malformed Salesforce CDC recordIds");
            }
        }
        SeaTunnelRow row =
                new SeaTunnelRow(
                        new Object[] {
                            config.getChannel(),
                            position.longValue(),
                            type,
                            header.path("entityName").asText(),
                            ids.toString(),
                            header.toString(),
                            payload.toString()
                        });
        row.setTableId(TABLE_ID);
        return row;
    }

    /**
     * Versioned state binds the replay ID to its channel and configured organization endpoint.
     *
     * <p>An unassigned reader has no position to save; pending ownership remains with the
     * enumerator.
     */
    @Override
    public List<SingleSplit> snapshotState(long checkpointId) throws IOException {
        synchronized (stateLock) {
            if (!assigned) {
                return Collections.emptyList();
            }
            ObjectNode state = mapper.createObjectNode();
            state.put("version", 1);
            state.put("channel", config.getChannel());
            state.put("instance_url", config.getParameters().getInstanceUrl());
            state.put("replay_id", replayId);
            return Collections.singletonList(new SingleSplit(mapper.writeValueAsBytes(state)));
        }
    }

    /**
     * Restores before enabling polling; a fresh enumerator assignment never resets restored state.
     */
    @Override
    public void addSplits(List<SingleSplit> splits) {
        synchronized (stateLock) {
            if (splits.size() != 1) {
                throw new IllegalArgumentException("Salesforce CDC requires exactly one split");
            }
            byte[] bytes = splits.get(0).getState();
            if (bytes == null) {
                assigned = true;
                return;
            }
            if (assigned) {
                throw new IllegalStateException(
                        "Salesforce CDC cannot replace an assigned replay position");
            }
            try {
                JsonNode state = mapper.readTree(bytes);
                if (state == null || !state.isObject()) {
                    throw new IllegalArgumentException("Invalid Salesforce CDC checkpoint JSON");
                }
                JsonNode position = state.path("replay_id");
                if (!state.path("version").isInt()
                        || state.path("version").intValue() != 1
                        || !config.getChannel().equals(state.path("channel").asText())
                        || !config.getParameters()
                                .getInstanceUrl()
                                .equals(state.path("instance_url").asText())
                        || !position.isIntegralNumber()
                        || !position.canConvertToLong()
                        || (position.longValue() < 0 && position.longValue() != -2)) {
                    throw new IllegalArgumentException("Incompatible Salesforce CDC checkpoint");
                }
                replayId = position.longValue();
                assigned = true;
            } catch (IOException invalid) {
                throw new IllegalArgumentException("Invalid Salesforce CDC checkpoint JSON");
            }
        }
    }

    @Override
    public void handleNoMoreSplits() {}

    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Sticky, non-blocking cancellation is safe before open and during an HTTP request.
     *
     * <p>It must not acquire the state or checkpoint lock while downstream collection is blocked.
     */
    @Override
    public void cancel() {
        closed = true;
        SalesforceStreamingClient activeClient = client;
        if (activeClient != null) {
            activeClient.cancel();
        }
    }

    /**
     * Closes the client even if the engine has already requested cancellation.
     *
     * <p>The subscription owns all HTTP resources; no background subscriber remains after close.
     */
    @Override
    public void close() throws IOException {
        cancel();
        if (client != null) {
            client.close();
        }
    }
}
