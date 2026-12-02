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

package org.apache.seatunnel.connectors.seatunnel.easysearch;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.FloatNode;
import org.apache.seatunnel.shade.com.google.common.collect.Lists;

import org.apache.seatunnel.api.common.PrepareFailException;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.easysearch.catalog.EasysearchDataTypeConvertor;
import org.apache.seatunnel.connectors.seatunnel.easysearch.exception.EasysearchConnectorException;
import org.apache.seatunnel.connectors.seatunnel.easysearch.serialize.source.DefaultSeaTunnelRowDeserializer;
import org.apache.seatunnel.connectors.seatunnel.easysearch.serialize.source.EasysearchRecord;

import org.apache.commons.collections4.CollectionUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class EasysearchSourceTest {

    @Test
    public void testPrepareWithEmptySource() throws PrepareFailException {
        List<String> source = Lists.newArrayList();

        Map<String, String> esFieldType = new HashMap<>();
        esFieldType.put("field1", "String");

        SeaTunnelRowType rowTypeInfo = null;
        EasysearchDataTypeConvertor EasySearchDataTypeConvertor = new EasysearchDataTypeConvertor();
        if (CollectionUtils.isEmpty(source)) {
            List<String> keys = new ArrayList<>(esFieldType.keySet());
            SeaTunnelDataType[] fieldTypes = new SeaTunnelDataType[keys.size()];
            for (int i = 0; i < keys.size(); i++) {
                String esType = esFieldType.get(keys.get(i));
                SeaTunnelDataType seaTunnelDataType =
                        EasySearchDataTypeConvertor.toSeaTunnelType(keys.get(i), esType);
                fieldTypes[i] = seaTunnelDataType;
            }
            rowTypeInfo = new SeaTunnelRowType(keys.toArray(new String[0]), fieldTypes);
        }

        Assertions.assertNotNull(rowTypeInfo);
        Assertions.assertEquals(rowTypeInfo.getFieldType(0), BasicType.STRING_TYPE);
    }

    /**
     * A search hit stores text columns as {@link String} and every other column as a Jackson node.
     * The deserializer resolves each dotted field path once per row type and converts a scalar node
     * without rendering it to a string first, so this test pins the value it produces for each
     * target type and for the columns that still have to go through the string conversion.
     */
    @Test
    public void testDeserializeConvertsDocumentColumnsToRow() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {
                            "id",
                            "big",
                            "ratio",
                            "small",
                            "tiny",
                            "flag",
                            "score",
                            "name",
                            "price",
                            "created",
                            "meta.key",
                            "text_id",
                            "missing",
                            "meta.absent"
                        },
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE,
                            BasicType.LONG_TYPE,
                            BasicType.DOUBLE_TYPE,
                            BasicType.SHORT_TYPE,
                            BasicType.BYTE_TYPE,
                            BasicType.BOOLEAN_TYPE,
                            BasicType.FLOAT_TYPE,
                            BasicType.STRING_TYPE,
                            new DecimalType(10, 2),
                            LocalTimeType.LOCAL_DATE_TIME_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE
                        });

        Map<String, Object> doc = new HashMap<>();
        doc.put("id", mapper.readTree("7"));
        doc.put("big", mapper.readTree("9000000000"));
        doc.put("ratio", mapper.readTree("2.5"));
        doc.put("small", mapper.readTree("12"));
        doc.put("tiny", mapper.readTree("3"));
        doc.put("flag", mapper.readTree("true"));
        doc.put("score", FloatNode.valueOf(1.5f));
        doc.put("name", "alice");
        doc.put("price", mapper.readTree("12.34"));
        doc.put("created", "2024-01-02 03:04:05");
        doc.put("meta", mapper.readTree("{\"key\":\"nested\"}"));
        doc.put("text_id", mapper.readTree("42"));

        SeaTunnelRow row =
                new DefaultSeaTunnelRowDeserializer(rowType)
                        .deserialize(new EasysearchRecord(doc, Collections.emptyList()));

        Assertions.assertEquals(Integer.valueOf(7), row.getField(0));
        Assertions.assertEquals(Long.valueOf(9000000000L), row.getField(1));
        Assertions.assertEquals(Double.valueOf(2.5d), row.getField(2));
        Assertions.assertEquals(Short.valueOf((short) 12), row.getField(3));
        Assertions.assertEquals(Byte.valueOf((byte) 3), row.getField(4));
        Assertions.assertEquals(Boolean.TRUE, row.getField(5));
        Assertions.assertEquals(Float.valueOf(1.5f), row.getField(6));
        Assertions.assertEquals("alice", row.getField(7));
        Assertions.assertEquals(new BigDecimal("12.34"), row.getField(8));
        Assertions.assertEquals(LocalDateTime.of(2024, 1, 2, 3, 4, 5), row.getField(9));
        Assertions.assertEquals("nested", row.getField(10));
        Assertions.assertEquals("42", row.getField(11));
        Assertions.assertNull(row.getField(12));
        Assertions.assertNull(row.getField(13));
    }

    /**
     * An integral value outside the range of the target type keeps failing exactly as it did when
     * the value was parsed from its string form, instead of being silently truncated.
     */
    @Test
    public void testDeserializeRejectsIntegralValueOutOfRange() throws Exception {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id"}, new SeaTunnelDataType[] {BasicType.INT_TYPE});
        Map<String, Object> doc = new HashMap<>();
        doc.put("id", new ObjectMapper().readTree("3000000000"));

        DefaultSeaTunnelRowDeserializer deserializer = new DefaultSeaTunnelRowDeserializer(rowType);
        EasysearchRecord record = new EasysearchRecord(doc, Collections.emptyList());

        Assertions.assertThrows(
                EasysearchConnectorException.class, () -> deserializer.deserialize(record));
    }

    /**
     * A date column accepts an epoch millisecond value as well as the literal formats the connector
     * documents, and still rejects a value it cannot parse.
     */
    @Test
    public void testDeserializeDateColumn() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"created"},
                        new SeaTunnelDataType[] {LocalTimeType.LOCAL_DATE_TIME_TYPE});

        Assertions.assertEquals(
                LocalDateTime.ofInstant(
                        Instant.ofEpochMilli(1700000000000L), ZoneId.systemDefault()),
                deserializeDate(rowType, "1700000000000"));
        Assertions.assertEquals(
                LocalDateTime.of(2024, 1, 2, 3, 4, 5),
                deserializeDate(rowType, "2024-01-02 03:04:05"));
        Assertions.assertEquals(
                LocalDateTime.of(2024, 1, 2, 3, 4, 5),
                deserializeDate(rowType, "2024-01-02T03:04:05"));
        Assertions.assertEquals(
                LocalDateTime.of(2024, 1, 2, 0, 0, 0), deserializeDate(rowType, "2024-01-02"));
        Assertions.assertThrows(
                EasysearchConnectorException.class,
                () -> deserializeDate(rowType, "1700000000000000000000"));
        // The epoch grammar is the one of Long.parseLong: leading zeros are valid beyond the
        // length of a long and Unicode decimal digits are digits too.
        Assertions.assertEquals(
                LocalDateTime.ofInstant(Instant.ofEpochMilli(1L), ZoneId.systemDefault()),
                deserializeDate(rowType, "00000000000000000000001"));
        Assertions.assertEquals(
                LocalDateTime.ofInstant(Instant.ofEpochMilli(123L), ZoneId.systemDefault()),
                deserializeDate(rowType, "\u0661\u0662\u0663"));
    }

    /**
     * A declared column whose name is only dots has no path segment, so the document cannot contain
     * it and the column stays null instead of failing the read.
     */
    @Test
    public void testDeserializeKeepsAnEmptyFieldPathNull() throws Exception {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {".", "id"},
                        new SeaTunnelDataType[] {BasicType.STRING_TYPE, BasicType.INT_TYPE});
        Map<String, Object> doc = new HashMap<>();
        doc.put("id", new ObjectMapper().readTree("7"));

        SeaTunnelRow row =
                new DefaultSeaTunnelRowDeserializer(rowType)
                        .deserialize(new EasysearchRecord(doc, Collections.emptyList()));

        Assertions.assertNull(row.getField(0));
        Assertions.assertEquals(Integer.valueOf(7), row.getField(1));
    }

    private static Object deserializeDate(SeaTunnelRowType rowType, String value) {
        Map<String, Object> doc = new HashMap<>();
        doc.put("created", value);
        return new DefaultSeaTunnelRowDeserializer(rowType)
                .deserialize(new EasysearchRecord(doc, Collections.emptyList()))
                .getField(0);
    }
}
