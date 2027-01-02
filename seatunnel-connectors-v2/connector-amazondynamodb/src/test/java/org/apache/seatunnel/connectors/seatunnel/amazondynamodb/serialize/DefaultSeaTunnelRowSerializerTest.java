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

package org.apache.seatunnel.connectors.seatunnel.amazondynamodb.serialize;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.amazondynamodb.config.AmazonDynamoDBConfig;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

class DefaultSeaTunnelRowSerializerTest {

    @Test
    void keepsNumericValuesOutsideIntRangeAndFractions() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {
                            "c_tinyint",
                            "c_smallint",
                            "c_int",
                            "c_bigint",
                            "c_float",
                            "c_double",
                            "c_decimal",
                            "c_array",
                            "c_map"
                        },
                        new SeaTunnelDataType<?>[] {
                            BasicType.BYTE_TYPE,
                            BasicType.SHORT_TYPE,
                            BasicType.INT_TYPE,
                            BasicType.LONG_TYPE,
                            BasicType.FLOAT_TYPE,
                            BasicType.DOUBLE_TYPE,
                            new DecimalType(20, 2),
                            ArrayType.LONG_ARRAY_TYPE,
                            new MapType<>(BasicType.STRING_TYPE, BasicType.DOUBLE_TYPE)
                        });
        SeaTunnelRow row =
                new SeaTunnelRow(
                        new Object[] {
                            (byte) 1,
                            (short) 2,
                            3,
                            3000000000L,
                            1.5f,
                            2.75d,
                            new BigDecimal("123456789012345678.99"),
                            new Long[] {Long.MAX_VALUE},
                            Collections.singletonMap("key", 0.25d)
                        });

        Map<String, AttributeValue> item =
                new DefaultSeaTunnelRowSerializer(rowType, config()).serialize(row).item();

        Assertions.assertEquals("1", item.get("c_tinyint").n());
        Assertions.assertEquals("2", item.get("c_smallint").n());
        Assertions.assertEquals("3", item.get("c_int").n());
        Assertions.assertEquals("3000000000", item.get("c_bigint").n());
        Assertions.assertEquals("1.5", item.get("c_float").n());
        Assertions.assertEquals("2.75", item.get("c_double").n());
        Assertions.assertEquals("123456789012345678.99", item.get("c_decimal").n());
        Assertions.assertEquals("9223372036854775807", item.get("c_array").l().get(0).n());
        Assertions.assertEquals("0.25", item.get("c_map").m().get("key").n());
        Assertions.assertEquals(
                row, new DefaultSeaTunnelRowDeserializer(rowType).deserialize(item));
    }

    private static AmazonDynamoDBConfig config() {
        Map<String, Object> options = new HashMap<>();
        options.put("url", "http://localhost:8000");
        options.put("region", "us-east-1");
        options.put("access_key_id", "id");
        options.put("secret_access_key", "key");
        options.put("table", "orders");
        return new AmazonDynamoDBConfig(ReadonlyConfig.fromMap(options));
    }
}
