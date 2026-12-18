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

package org.apache.seatunnel.connectors.seatunnel.iotdbv2.serialize.relational;

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import shaded.org.apache.tsfile.enums.TSDataType;

import java.util.Arrays;
import java.util.Collections;

class RelationalSeaTunnelRowSerializerTest {

    private RelationalSeaTunnelRowSerializer createSerializer() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"device_id", "tag_field", "att_field", "s0"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.FLOAT_TYPE
                        });
        return new RelationalSeaTunnelRowSerializer(
                rowType,
                "test_db",
                "device_id",
                "",
                Collections.singletonList("tag_field"),
                Collections.singletonList("att_field"),
                Collections.singletonList("s0"),
                Collections.singletonList(TSDataType.FLOAT));
    }

    @Test
    void nullTagAndAttributeValuesArePreserved() {
        IoTDBv2RelationalRecord record =
                createSerializer()
                        .serialize(new SeaTunnelRow(new Object[] {"device1", null, null, 1.5f}));

        Assertions.assertEquals("device1", record.getTableName());
        Assertions.assertEquals(Collections.singletonList(null), record.getTags());
        Assertions.assertEquals(Collections.singletonList(null), record.getAttributes());
        Assertions.assertEquals(Collections.singletonList(1.5f), record.getFields());
    }

    @Test
    void nonNullTagAndAttributeValuesAreUnchanged() {
        IoTDBv2RelationalRecord record =
                createSerializer()
                        .serialize(
                                new SeaTunnelRow(new Object[] {"device1", "tag1", "att1", 2.5f}));

        Assertions.assertEquals(Arrays.asList("tag1"), record.getTags());
        Assertions.assertEquals(Arrays.asList("att1"), record.getAttributes());
        Assertions.assertEquals(Collections.singletonList(2.5f), record.getFields());
    }
}
