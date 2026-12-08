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

package org.apache.seatunnel.connectors.seatunnel.meilisearch.sink;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.SerializerProvider;

import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.format.json.RowToJsonConverters;

import java.io.IOException;
import java.util.Arrays;
import java.util.Map;

/** Stream containers so a wide row never needs a second, in-memory JSON tree. */
interface DocumentEncoder {
    void write(JsonGenerator json, Object value) throws IOException;

    static DocumentEncoder forType(SeaTunnelDataType<?> type, ObjectMapper mapper) {
        DocumentEncoder nonNull;
        switch (type.getSqlType()) {
            case ROW:
                SeaTunnelRowType rowType = (SeaTunnelRowType) type;
                String[] names = rowType.getFieldNames();
                DocumentEncoder[] fields =
                        Arrays.stream(rowType.getFieldTypes())
                                .map(field -> forType(field, mapper))
                                .toArray(DocumentEncoder[]::new);
                nonNull =
                        (json, value) -> {
                            SeaTunnelRow row = (SeaTunnelRow) value;
                            json.writeStartObject();
                            for (int i = 0; i < fields.length; i++) {
                                json.writeFieldName(names[i]);
                                fields[i].write(json, row.getField(i));
                            }
                            json.writeEndObject();
                        };
                break;
            case ARRAY:
                DocumentEncoder element =
                        forType(((ArrayType<?, ?>) type).getElementType(), mapper);
                nonNull =
                        (json, value) -> {
                            json.writeStartArray();
                            for (Object entry : (Object[]) value) {
                                element.write(json, entry);
                            }
                            json.writeEndArray();
                        };
                break;
            case MAP:
                MapType<?, ?> mapType = (MapType<?, ?>) type;
                RowToJsonConverters.RowToJsonConverter keyConverter =
                        new RowToJsonConverters().createConverter(mapType.getKeyType());
                DocumentEncoder mapValue = forType(mapType.getValueType(), mapper);
                nonNull =
                        (json, value) -> {
                            json.writeStartObject();
                            for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                                JsonNode key = keyConverter.convert(mapper, null, entry.getKey());
                                json.writeFieldName(
                                        key.isTextual() ? key.textValue() : key.toString());
                                mapValue.write(json, entry.getValue());
                            }
                            json.writeEndObject();
                        };
                break;
            default:
                RowToJsonConverters.RowToJsonConverter scalar =
                        new RowToJsonConverters().createConverter(type);
                SerializerProvider provider = mapper.getSerializerProviderInstance();
                nonNull =
                        (json, value) -> {
                            JsonNode node = scalar.convert(mapper, null, value);
                            if (node == null) {
                                json.writeNull();
                            } else {
                                node.serialize(json, provider);
                            }
                        };
        }
        return (json, value) -> {
            if (value == null) {
                json.writeNull();
            } else {
                nonNull.write(json, value);
            }
        };
    }
}
