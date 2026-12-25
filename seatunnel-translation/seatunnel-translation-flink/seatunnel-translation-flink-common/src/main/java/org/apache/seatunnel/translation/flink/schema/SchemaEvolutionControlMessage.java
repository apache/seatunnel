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

package org.apache.seatunnel.translation.flink.schema;

import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.util.HashMap;
import java.util.Map;

/** Internal data-plane control messages used by Flink schema evolution operators. */
public final class SchemaEvolutionControlMessage {

    static final char SEQUENCE_SEPARATOR = '#';
    private static final char TABLE_SEPARATOR = '|';

    public static final String SCHEMA_CHANGE_BROADCAST = "schema_change_broadcast";
    public static final String SCHEMA_CHANGE_EVENT = "schema_change_event";
    public static final String SCHEMA_CHANGE_ID = "schema_change_id";
    public static final String SCHEMA_CHANGE_FILTERED = "schema_change_filtered";
    public static final String REQUIRED_SCHEMA_CHANGE_ID = "required_schema_change_id";

    private SchemaEvolutionControlMessage() {}

    public static boolean isSchemaBroadcast(SeaTunnelRow row) {
        if (row == null) {
            return false;
        }
        Map<String, Object> options = row.getOptionsOrNull();
        return options != null && options.get(SCHEMA_CHANGE_BROADCAST) instanceof SchemaChangeEvent;
    }

    public static SchemaChangeEvent schemaChangeEvent(SeaTunnelRow row) {
        if (row == null) {
            return null;
        }
        Map<String, Object> options = row.getOptionsOrNull();
        if (options == null) {
            return null;
        }
        Object event = options.get(SCHEMA_CHANGE_BROADCAST);
        return event instanceof SchemaChangeEvent ? (SchemaChangeEvent) event : null;
    }

    /**
     * Scopes a schema-change producer ID to a specific source table so per-table sequences remain
     * independent across broadcast control routing.
     */
    public static String tableScopedProducerId(String producerId, String tableKey) {
        if (producerId == null || tableKey == null || tableKey.isEmpty()) {
            return producerId;
        }
        return producerId + TABLE_SEPARATOR + tableKey;
    }

    public static String schemaChangeId(String producerId, long sequence) {
        return producerId + SEQUENCE_SEPARATOR + sequence;
    }

    public static String schemaChangeProducerId(String schemaChangeId) {
        int separator =
                schemaChangeId == null ? -1 : schemaChangeId.lastIndexOf(SEQUENCE_SEPARATOR);
        if (separator <= 0 || separator == schemaChangeId.length() - 1) {
            return null;
        }
        return schemaChangeId.substring(0, separator);
    }

    public static long schemaChangeSequence(String schemaChangeId) {
        int separator =
                schemaChangeId == null ? -1 : schemaChangeId.lastIndexOf(SEQUENCE_SEPARATOR);
        if (separator <= 0 || separator == schemaChangeId.length() - 1) {
            return -1L;
        }
        try {
            return Long.parseLong(schemaChangeId.substring(separator + 1));
        } catch (NumberFormatException ignored) {
            return -1L;
        }
    }

    public static String schemaChangeId(SeaTunnelRow row) {
        if (row == null) {
            return null;
        }
        Map<String, Object> options = row.getOptionsOrNull();
        if (options != null) {
            Object eventId = options.get(SCHEMA_CHANGE_ID);
            if (eventId instanceof String) {
                return (String) eventId;
            }
        }
        return null;
    }

    public static boolean isFilteredSchemaChange(SeaTunnelRow row) {
        if (row == null) {
            return false;
        }
        Map<String, Object> options = row.getOptionsOrNull();
        return options != null && Boolean.TRUE.equals(options.get(SCHEMA_CHANGE_FILTERED));
    }

    /** Maps a schema command through a transform while retaining its source-side dependency ID. */
    public static SeaTunnelRow transformedSchemaChangeRow(
            SeaTunnelRow sourceRow, SchemaChangeEvent transformedEvent) {
        Map<String, Object> sourceOptions = sourceRow.getOptionsOrNull();
        Map<String, Object> options =
                sourceOptions == null ? new HashMap<>() : new HashMap<>(sourceOptions);
        if (transformedEvent == null) {
            options.put(SCHEMA_CHANGE_FILTERED, true);
        } else {
            options.put(SCHEMA_CHANGE_BROADCAST, transformedEvent);
            options.remove(SCHEMA_CHANGE_FILTERED);
        }
        SeaTunnelRow transformedRow = new SeaTunnelRow(0);
        transformedRow.setOptions(options);
        return transformedRow;
    }

    public static void requireSchemaChange(SeaTunnelRow row, String schemaChangeId) {
        if (row == null || schemaChangeId == null) {
            return;
        }
        row.getOptions().put(REQUIRED_SCHEMA_CHANGE_ID, schemaChangeId);
    }

    /** Copies an internal schema dependency when a transform creates a replacement row. */
    public static void copyRequiredSchemaChange(SeaTunnelRow source, SeaTunnelRow target) {
        if (target == null) {
            return;
        }
        String requiredChangeId = requiredSchemaChangeId(source);
        if (requiredChangeId == null || requiredChangeId.equals(requiredSchemaChangeId(target))) {
            return;
        }
        target.getOptions().put(REQUIRED_SCHEMA_CHANGE_ID, requiredChangeId);
    }

    public static String requiredSchemaChangeId(SeaTunnelRow row) {
        if (row == null) {
            return null;
        }
        Map<String, Object> options = row.getOptionsOrNull();
        if (options == null) {
            return null;
        }
        Object requiredChangeId = options.get(REQUIRED_SCHEMA_CHANGE_ID);
        return requiredChangeId instanceof String ? (String) requiredChangeId : null;
    }

    public static void clearRequiredSchemaChange(SeaTunnelRow row) {
        if (row == null) {
            return;
        }
        Map<String, Object> existingOptions = row.getOptionsOrNull();
        if (existingOptions == null || !existingOptions.containsKey(REQUIRED_SCHEMA_CHANGE_ID)) {
            return;
        }
        if (existingOptions.size() == 1) {
            row.setOptions(null);
            return;
        }
        Map<String, Object> options = row.getOptions();
        options.remove(REQUIRED_SCHEMA_CHANGE_ID);
        if (options.isEmpty()) {
            row.setOptions(null);
        }
    }

    public static SeaTunnelRow sinkSchemaChangeRow(SchemaChangeEvent event, String schemaChangeId) {
        SeaTunnelRow schemaRow = new SeaTunnelRow(0);
        Map<String, Object> options = new HashMap<>();
        options.put(SCHEMA_CHANGE_EVENT, event);
        options.put(SCHEMA_CHANGE_ID, schemaChangeId);
        schemaRow.setOptions(options);
        return schemaRow;
    }
}
