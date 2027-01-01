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

package org.apache.seatunnel.connectors.seatunnel.websocket.sink;

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class WebSocketSinkPayloadTest {
    @Test
    void preservesRecordFieldsAndOuterMapKeys() throws Exception {
        Map<Object, String> inner = new LinkedHashMap<>();
        inner.put(1, "first");
        inner.put(2, "雪");
        inner.put("1", "last");
        MapType<Integer, String> innerType =
                new MapType<>(BasicType.INT_TYPE, BasicType.STRING_TYPE);
        SeaTunnelRowType type =
                new SeaTunnelRowType(
                        new String[] {"nested", "outer"},
                        new SeaTunnelDataType<?>[] {
                            innerType, new MapType<>(BasicType.STRING_TYPE, innerType)
                        });
        WebSocketSinkPayload payload = new WebSocketSinkPayload(type);

        byte[] json =
                payload.json(new SeaTunnelRow(new Object[] {inner, Map.of("entry", inner)}), 4096);

        assertEquals(
                "{\"nested\":{\"1\":\"last\",\"2\":\"雪\"},"
                        + "\"outer\":{\"entry\":{\"1\":\"last\",\"2\":\"雪\"}}}",
                new String(json, StandardCharsets.UTF_8));
    }
}
