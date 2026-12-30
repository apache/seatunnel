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

package org.apache.seatunnel.connectors.seatunnel.mongodb.serde;

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import org.bson.BsonDocument;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

class RowDataToBsonConvertersTest {

    @Test
    void testDecimalOverflowKeepsSinkException() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"amount"},
                        new SeaTunnelDataType<?>[] {new DecimalType(5, 2)});
        RowDataToBsonConverters.RowDataToBsonConverter converter =
                RowDataToBsonConverters.createConverter(rowType);
        SeaTunnelRow overflow = new SeaTunnelRow(new Object[] {new BigDecimal("999.995")});

        Assertions.assertThrows(NullPointerException.class, () -> converter.convert(overflow));
        BsonDocument document =
                converter.convert(new SeaTunnelRow(new Object[] {new BigDecimal("999.994")}));
        Assertions.assertEquals(
                new BigDecimal("999.99"),
                document.getDecimal128("amount").decimal128Value().bigDecimalValue());
    }

    @Test
    void testTinyIntPreservesSignInBsonInt32() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"value"}, new SeaTunnelDataType<?>[] {BasicType.BYTE_TYPE});
        RowDataToBsonConverters.RowDataToBsonConverter converter =
                RowDataToBsonConverters.createConverter(rowType);

        for (int value = Byte.MIN_VALUE; value <= Byte.MAX_VALUE; value++) {
            BsonDocument document =
                    converter.convert(new SeaTunnelRow(new Object[] {(byte) value}));
            Assertions.assertEquals(value, document.getInt32("value").getValue());
        }
    }
}
