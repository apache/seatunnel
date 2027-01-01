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

package org.apache.seatunnel.connectors.seatunnel.opcua;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.eclipse.milo.opcua.stack.core.types.builtin.DataValue;
import org.eclipse.milo.opcua.stack.core.types.builtin.DateTime;
import org.eclipse.milo.opcua.stack.core.types.builtin.StatusCode;
import org.eclipse.milo.opcua.stack.core.types.builtin.Variant;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;

import static org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned.ushort;
import static org.junit.jupiter.api.Assertions.assertEquals;

class OpcUaRowsTest {
    @Test
    void preservesBothWireTimestampsAndTheirPicosecondsExactly() throws Exception {
        OpcUaSettings settings =
                new OpcUaSettings(
                        ReadonlyConfig.fromMap(
                                Map.of(
                                        "endpoint",
                                        "opc.tcp://localhost:4840/fixture",
                                        "security_policy",
                                        "None",
                                        "allow_insecure",
                                        true,
                                        "nodes",
                                        Map.of("sample", "ns=2;i=42"))));
        DataValue data =
                new DataValue(
                        new Variant(42),
                        StatusCode.GOOD,
                        new DateTime(Instant.parse("1969-12-31T23:59:59.999999900Z")),
                        ushort(73),
                        new DateTime(Instant.parse("2024-01-01T00:00:00.123456700Z")),
                        ushort(29));
        SeaTunnelRow row = new OpcUaRows(settings, "opcua").value("ns=2;i=42", "sample", data);
        assertEquals("1969-12-31T23:59:59.999999900Z", row.getField(11));
        assertEquals(73, row.getField(12));
        assertEquals("2024-01-01T00:00:00.123456700Z", row.getField(13));
        assertEquals(29, row.getField(14));
    }
}
