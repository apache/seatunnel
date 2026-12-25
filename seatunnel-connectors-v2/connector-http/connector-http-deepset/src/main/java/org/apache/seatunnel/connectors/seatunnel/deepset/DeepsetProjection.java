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
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.format.json.RowToJsonConverters;
import org.apache.seatunnel.format.json.RowToJsonConverters.RowToJsonConverter;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;

/**
 * Projects named SeaTunnel columns to document content and metadata.
 *
 * <p>The content column is excluded from metadata conversion to avoid duplicating a large file.
 */
final class DeepsetProjection implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final String OPERATION = "document";
    private final DeepsetConfig options;
    private final String[] fields;
    private final int keyIndex;
    private final int contentIndex;
    private final RowToJsonConverter[] converters;

    DeepsetProjection(DeepsetConfig options, SeaTunnelRowType rowType) {
        this.options = options;
        fields = rowType.getFieldNames();
        keyIndex = stringField(rowType, options.keyField, "document_key_field");
        contentIndex = stringField(rowType, options.contentField, "content_field");
        converters = new RowToJsonConverter[fields.length];
        Set<String> names = new HashSet<>();
        RowToJsonConverters mapper = new RowToJsonConverters();
        for (int i = 0; i < fields.length; i++) {
            String field = fields[i];
            if (field == null
                    || field.isBlank()
                    || !names.add(field)
                    || DeepsetDocument.OWNER_FIELD.equals(field)
                    || DeepsetDocument.FINGERPRINT_FIELD.equals(field)) {
                throw DeepsetConfig.invalid(
                        "schema", "empty, duplicate or reserved metadata field");
            }
            if (i != contentIndex) {
                converters[i] = mapper.createConverter(rowType.getFieldType(i));
            }
        }
    }

    DeepsetDocument document(SeaTunnelRow row, String workspaceId) throws DeepsetWriteException {
        if (row.getArity() != fields.length) {
            throw DeepsetWriteException.failure(
                    OPERATION, "row arity differs from the bound schema");
        }
        Object key = row.getField(keyIndex);
        Object value = row.getField(contentIndex);
        if (!(key instanceof String) || ((String) key).isBlank()) {
            throw DeepsetWriteException.failure(
                    OPERATION, "document key must be a nonempty STRING");
        }
        if (!(value instanceof String)) {
            throw DeepsetWriteException.failure(OPERATION, "document content must be a STRING");
        }
        String documentKey = (String) key;
        utf8(documentKey, 4096, "document key");
        byte[] contents = utf8((String) value, options.documentBytes, "max_document_bytes");
        String owner = DeepsetConfig.digest(workspaceId, options.namespace, documentKey);
        ObjectNode meta = metadata(row);
        meta.put(DeepsetDocument.OWNER_FIELD, owner);
        String canonical = DeepsetJson.record(DeepsetJson.canonical(meta), OPERATION);
        String fingerprint =
                DeepsetConfig.digest(
                        contents, utf8(canonical, options.metadataBytes, "max_metadata_bytes"));
        meta.put(DeepsetDocument.FINGERPRINT_FIELD, fingerprint);
        String wire = DeepsetJson.record(DeepsetJson.canonical(meta), OPERATION);
        utf8(wire, options.metadataBytes, "max_metadata_bytes");
        return new DeepsetDocument(
                "seatunnel-" + owner + ".md", owner, fingerprint, contents, wire);
    }

    private ObjectNode metadata(SeaTunnelRow row) throws DeepsetWriteException {
        ObjectNode metadata = DeepsetJson.object();
        int remaining = options.metadataBytes;
        try {
            for (int i = 0; i < fields.length; i++) {
                if (i != contentIndex) {
                    JsonNode value =
                            converters[i].convert(DeepsetJson.mapper(), null, row.getField(i));
                    remaining = validate(value, 0, remaining - fields[i].length());
                    metadata.set(fields[i], value);
                }
            }
        } catch (RuntimeException malformed) {
            throw DeepsetWriteException.failure(OPERATION, "could not encode typed metadata");
        }
        return metadata;
    }

    private static int validate(JsonNode value, int depth, int remaining)
            throws DeepsetWriteException {
        if (depth > 48
                || ((value.isFloat() || value.isDouble())
                        && !Double.isFinite(value.doubleValue()))) {
            throw DeepsetWriteException.failure(
                    OPERATION, "invalid metadata nesting or numeric value");
        }
        // Reject a minimum-size overflow before creating the complete encoded metadata string.
        int cost = value.isValueNode() ? Math.max(1, value.asText().length()) : 1;
        if (cost > remaining) {
            throw DeepsetWriteException.failure(OPERATION, "payload exceeds max_metadata_bytes");
        }
        int available = remaining - cost;
        if (value.isObject()) {
            for (Iterator<Map.Entry<String, JsonNode>> items = value.fields(); items.hasNext(); ) {
                Map.Entry<String, JsonNode> field = items.next();
                available =
                        validate(field.getValue(), depth + 1, available - field.getKey().length());
            }
        } else {
            for (JsonNode child : value) {
                available = validate(child, depth + 1, available);
            }
        }
        return available;
    }

    private static int stringField(SeaTunnelRowType type, String name, String option) {
        String[] names = type.getFieldNames();
        for (int i = 0; i < names.length; i++) {
            if (name.equals(names[i]) && BasicType.STRING_TYPE.equals(type.getFieldType(i))) {
                return i;
            }
        }
        throw DeepsetConfig.invalid(option, "expected a named STRING input column");
    }

    private static byte[] utf8(String text, int max, String limit) throws DeepsetWriteException {
        if (text.length() > max) {
            throw DeepsetWriteException.failure(OPERATION, "payload exceeds " + limit);
        }
        // Count before allocating the bytes. A non-ASCII string may use more than one byte per
        // unit.
        int bytes = 0;
        for (int i = 0; i < text.length(); i++) {
            char unit = text.charAt(i);
            if (Character.isHighSurrogate(unit)
                    && i + 1 < text.length()
                    && Character.isLowSurrogate(text.charAt(i + 1))) {
                bytes += 4;
                i++;
            } else if (Character.isSurrogate(unit)) {
                throw DeepsetWriteException.failure(OPERATION, "malformed UTF-8 input text");
            } else if (unit < 0x80) {
                bytes++;
            } else {
                bytes += unit < 0x800 ? 2 : 3;
            }
            if (bytes > max) {
                throw DeepsetWriteException.failure(OPERATION, "UTF-8 payload exceeds " + limit);
            }
        }
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
