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

package org.apache.seatunnel.connectors.seatunnel.paimon.utils;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorException;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryArray;
import org.apache.paimon.data.BinaryArrayWriter;
import org.apache.paimon.data.BinaryMap;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.serializer.InternalArraySerializer;
import org.apache.paimon.data.serializer.InternalMapSerializer;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.DateTimeUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import lombok.extern.slf4j.Slf4j;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Unit tests for {@link RowConverter} */
@Slf4j
public class RowConverterTest {

    private SeaTunnelRow seaTunnelRow;

    private InternalRow internalRow;

    private SeaTunnelRowType seaTunnelRowType;

    private volatile boolean isCaseSensitive = false;
    private volatile boolean subtractOneFieldInSource = false;
    private volatile int index = 0;
    private static final String[] fieldNames = {
        "c_tinyint",
        "c_smallint",
        "c_int",
        "c_bigint",
        "c_float",
        "c_double",
        "c_decimal",
        "c_string",
        "c_bytes",
        "c_boolean",
        "c_date",
        "c_timestamp",
        "c_map",
        "c_array",
        "c_time"
    };

    public static final SeaTunnelDataType<?>[] seaTunnelDataTypes = {
        BasicType.BYTE_TYPE,
        BasicType.SHORT_TYPE,
        BasicType.INT_TYPE,
        BasicType.LONG_TYPE,
        BasicType.FLOAT_TYPE,
        BasicType.DOUBLE_TYPE,
        new DecimalType(30, 8),
        BasicType.STRING_TYPE,
        PrimitiveByteArrayType.INSTANCE,
        BasicType.BOOLEAN_TYPE,
        LocalTimeType.LOCAL_DATE_TYPE,
        LocalTimeType.LOCAL_DATE_TIME_TYPE,
        new MapType<>(BasicType.STRING_TYPE, BasicType.STRING_TYPE),
        ArrayType.STRING_ARRAY_TYPE,
        LocalTimeType.LOCAL_TIME_TYPE
    };

    public static final List<String> KEY_NAME_LIST = Arrays.asList("c_tinyint");

    public TableSchema getTableSchema(int decimalPrecision, int decimalScale) {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.TINYINT(),
                            DataTypes.SMALLINT(),
                            DataTypes.INT(),
                            DataTypes.BIGINT(),
                            DataTypes.FLOAT(),
                            DataTypes.DOUBLE(),
                            DataTypes.DECIMAL(decimalPrecision, decimalScale),
                            DataTypes.STRING(),
                            DataTypes.BYTES(),
                            DataTypes.BOOLEAN(),
                            DataTypes.DATE(),
                            DataTypes.TIMESTAMP(),
                            DataTypes.MAP(DataTypes.STRING(), DataTypes.STRING()),
                            DataTypes.ARRAY(DataTypes.STRING()),
                            DataTypes.TIME()
                        },
                        new String[] {
                            "c_tinyint",
                            "c_smallint",
                            "c_int",
                            "c_bigint",
                            "c_float",
                            "c_double",
                            "c_decimal",
                            "c_string",
                            "c_bytes",
                            "c_boolean",
                            "c_date",
                            "c_timestamp",
                            "c_map",
                            "c_array",
                            "c_time",
                        });

        return new TableSchema(
                0,
                TableSchema.newFields(rowType),
                rowType.getFieldCount(),
                Collections.EMPTY_LIST,
                KEY_NAME_LIST,
                Collections.EMPTY_MAP,
                "");
    }

    @BeforeEach
    public void generateTestData() {
        initSeaTunnelRowTypeCaseSensitive(isCaseSensitive, index, subtractOneFieldInSource);
        byte tinyint = 1;
        short smallint = 2;
        int intNum = 3;
        long bigint = 4L;
        float floatNum = 5.0f;
        double doubleNum = 6.789;
        BigDecimal decimal = new BigDecimal("123456789.00000000");
        String string = "paimon";
        byte[] bytes = new byte[] {1, 2, 3, 4};
        boolean booleanValue = false;
        LocalDate date = LocalDate.of(1996, 3, 16);
        LocalTime time = LocalTime.of(12, 0, 0);
        LocalDateTime timestamp = LocalDateTime.of(1996, 3, 16, 4, 16, 20);
        Map<String, String> map = new HashMap<>();
        map.put("name", "paimon");
        String[] strings = new String[] {"paimon", "seatunnel"};
        Object[] objects = new Object[15];
        objects[0] = tinyint;
        objects[1] = smallint;
        objects[2] = intNum;
        objects[3] = bigint;
        objects[4] = floatNum;
        objects[5] = doubleNum;
        objects[6] = decimal;
        objects[7] = string;
        objects[8] = bytes;
        objects[9] = booleanValue;
        objects[10] = date;
        objects[11] = timestamp;
        objects[12] = map;
        objects[13] = strings;
        objects[14] = time;
        seaTunnelRow = new SeaTunnelRow(objects);
        BinaryRow binaryRow = new BinaryRow(15);
        BinaryRowWriter binaryRowWriter = new BinaryRowWriter(binaryRow);
        binaryRowWriter.writeByte(0, tinyint);
        binaryRowWriter.writeShort(1, smallint);
        binaryRowWriter.writeInt(2, intNum);
        binaryRowWriter.writeLong(3, bigint);
        binaryRowWriter.writeFloat(4, floatNum);
        binaryRowWriter.writeDouble(5, doubleNum);
        binaryRowWriter.writeDecimal(6, Decimal.fromBigDecimal(decimal, 30, 8), 30);
        binaryRowWriter.writeString(7, BinaryString.fromString(string));
        binaryRowWriter.writeBinary(8, bytes);
        binaryRowWriter.writeBoolean(9, booleanValue);
        binaryRowWriter.writeInt(10, DateTimeUtils.toInternal(date));
        binaryRowWriter.writeTimestamp(11, Timestamp.fromLocalDateTime(timestamp), 6);
        BinaryArray binaryArray = new BinaryArray();
        BinaryArrayWriter binaryArrayWriter =
                new BinaryArrayWriter(
                        binaryArray, 1, BinaryArray.calculateFixLengthPartSize(DataTypes.STRING()));
        binaryArrayWriter.writeString(0, BinaryString.fromString("name"));
        binaryArrayWriter.complete();
        BinaryArray binaryArray1 = new BinaryArray();
        BinaryArrayWriter binaryArrayWriter1 =
                new BinaryArrayWriter(
                        binaryArray1,
                        1,
                        BinaryArray.calculateFixLengthPartSize(DataTypes.STRING()));
        binaryArrayWriter1.writeString(0, BinaryString.fromString("paimon"));
        binaryArrayWriter1.complete();
        BinaryMap binaryMap = BinaryMap.valueOf(binaryArray, binaryArray1);
        binaryRowWriter.writeMap(
                12, binaryMap, new InternalMapSerializer(DataTypes.STRING(), DataTypes.STRING()));
        BinaryArray binaryArray2 = new BinaryArray();
        BinaryArrayWriter binaryArrayWriter2 =
                new BinaryArrayWriter(
                        binaryArray2,
                        2,
                        BinaryArray.calculateFixLengthPartSize(DataTypes.STRING()));
        binaryArrayWriter2.writeString(0, BinaryString.fromString("paimon"));
        binaryArrayWriter2.writeString(1, BinaryString.fromString("seatunnel"));
        binaryArrayWriter2.complete();
        binaryRowWriter.writeArray(
                13, binaryArray2, new InternalArraySerializer(DataTypes.STRING()));
        binaryRowWriter.writeInt(14, DateTimeUtils.toInternal(time));
        internalRow = binaryRow;
    }

    private void initSeaTunnelRowTypeCaseSensitive(
            boolean isUpperCase, int index, boolean subtractOneFieldInSource) {
        String[] oneUpperCaseFieldNames =
                Arrays.copyOf(
                        fieldNames,
                        subtractOneFieldInSource ? fieldNames.length - 1 : fieldNames.length);
        if (isUpperCase) {
            oneUpperCaseFieldNames[index] = oneUpperCaseFieldNames[index].toUpperCase();
        }
        SeaTunnelDataType<?>[] newSeaTunnelDataTypes =
                Arrays.copyOf(
                        seaTunnelDataTypes,
                        subtractOneFieldInSource
                                ? seaTunnelDataTypes.length - 1
                                : fieldNames.length);
        seaTunnelRowType = new SeaTunnelRowType(oneUpperCaseFieldNames, newSeaTunnelDataTypes);
    }

    @Test
    public void seaTunnelToPaimon() {
        TableSchema sinkTableSchema = getTableSchema(30, 8);
        SeaTunnelRuntimeException actualException =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () ->
                                RowConverter.reconvert(
                                        seaTunnelRow, seaTunnelRowType, getTableSchema(10, 10)));
        SeaTunnelRuntimeException exceptedException =
                CommonError.writeRowErrorWithSchemaIncompatibleSchema(
                        "Paimon",
                        "c_decimal" + StringUtils.SPACE + "DECIMAL",
                        "`c_decimal` DECIMAL(30, 8)",
                        "`c_decimal` DECIMAL(10, 10)");
        Assertions.assertEquals(exceptedException.getMessage(), actualException.getMessage());

        InternalRow reconvert =
                RowConverter.reconvert(seaTunnelRow, seaTunnelRowType, sinkTableSchema);
        Assertions.assertEquals(reconvert, internalRow);

        subtractOneFieldInSource = true;
        generateTestData();
        SeaTunnelRuntimeException fieldNumsActualException =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () ->
                                RowConverter.reconvert(
                                        seaTunnelRow, seaTunnelRowType, sinkTableSchema));
        SeaTunnelRuntimeException fieldNumsExceptException =
                CommonError.writeRowErrorWithFieldsCountNotMatch(
                        "Paimon",
                        seaTunnelRowType.getTotalFields(),
                        sinkTableSchema.fields().size());
        Assertions.assertEquals(
                fieldNumsExceptException.getMessage(), fieldNumsActualException.getMessage());

        subtractOneFieldInSource = false;
        isCaseSensitive = true;

        for (int i = 0; i < fieldNames.length; i++) {
            index = i;
            generateTestData();
            String sourceFieldName = seaTunnelRowType.getFieldName(i);
            DataType exceptDataType =
                    RowTypeConverter.reconvert(sourceFieldName, seaTunnelRowType.getFieldType(i));
            DataField exceptDataField = new DataField(i, sourceFieldName, exceptDataType);
            SeaTunnelRuntimeException actualException1 =
                    Assertions.assertThrows(
                            SeaTunnelRuntimeException.class,
                            () ->
                                    RowConverter.reconvert(
                                            seaTunnelRow, seaTunnelRowType, sinkTableSchema));
            Assertions.assertEquals(
                    CommonError.writeRowErrorWithSchemaIncompatibleSchema(
                                    "Paimon",
                                    sourceFieldName
                                            + StringUtils.SPACE
                                            + seaTunnelRowType.getFieldType(i).getSqlType(),
                                    exceptDataField.asSQLString(),
                                    sinkTableSchema.fields().get(i).asSQLString())
                            .getMessage(),
                    actualException1.getMessage());
        }
    }

    @Test
    public void paimonToSeaTunnel() {
        SeaTunnelRow convert =
                RowConverter.convert(internalRow, seaTunnelRowType, getTableSchema(10, 10));
        Assertions.assertEquals(convert, seaTunnelRow);
    }

    @Test
    public void decimalToPaimon() {
        SeaTunnelRowType sourceType =
                new SeaTunnelRowType(
                        new String[] {"f0"}, new SeaTunnelDataType[] {new DecimalType(4, 1)});
        TableSchema sinkSchema =
                new TableSchema(
                        0,
                        TableSchema.newFields(RowType.of(DataTypes.DECIMAL(4, 2))),
                        1,
                        Collections.EMPTY_LIST,
                        KEY_NAME_LIST,
                        Collections.EMPTY_MAP,
                        "");
        SeaTunnelRow data = new SeaTunnelRow(new Object[] {new BigDecimal("123.4")});

        Assertions.assertThrowsExactly(
                PaimonConnectorException.class,
                () -> {
                    try {
                        RowConverter.reconvert(data, sourceType, sinkSchema);
                    } catch (Exception e) {
                        Assertions.assertEquals(
                                "ErrorCode:[PAIMON-11], ErrorDescription:[decimal type precision is incompatible. ] - `f0` field value is: 123.4, except field schema of sink is `f0` DECIMAL(4, 1), but the field in sink table with actual schema is `f0` DECIMAL(4, 2). Please check the schema of the sink table.",
                                e.getMessage());
                        throw e;
                    }
                });
    }

    @Test
    public void seaTunnelToPaimonWithNestedRow() {
        SeaTunnelRowType sourceType = nestedRowType(BasicType.STRING_TYPE);
        SeaTunnelRow data = nestedRowData("Alice");
        RowType sinkRowType =
                nestedPaimonRowType(
                        RowType.of(
                                new DataType[] {DataTypes.BIGINT(), DataTypes.STRING()},
                                new String[] {"id", "name"}));

        InternalRow actual = RowConverter.reconvert(data, sourceType, tableSchema(sinkRowType));

        Assertions.assertEquals(1L, actual.getLong(0));
        InternalRow buyer = actual.getRow(1, 2);
        Assertions.assertEquals(1001L, buyer.getLong(0));
        Assertions.assertEquals("Alice", buyer.getString(1).toString());
        Assertions.assertEquals(
                new BigDecimal("20.50"), actual.getDecimal(2, 10, 2).toBigDecimal());
    }

    @Test
    public void seaTunnelToPaimonWithNestedRowFieldCountMismatch() {
        SeaTunnelRowType sourceType = nestedRowType(BasicType.STRING_TYPE);
        SeaTunnelRow data = nestedRowData("Alice");
        RowType sinkRowType =
                nestedPaimonRowType(
                        RowType.of(new DataType[] {DataTypes.BIGINT()}, new String[] {"id"}));

        SeaTunnelRuntimeException actual =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> RowConverter.reconvert(data, sourceType, tableSchema(sinkRowType)));

        Assertions.assertEquals(
                CommonError.writeRowErrorWithFieldsCountNotMatch("Paimon", 2, 1).getMessage(),
                actual.getMessage());
    }

    @Test
    public void seaTunnelToPaimonRejectsIncompatibleNestedRowSchema() {
        SeaTunnelRowType sourceType = nestedRowType(BasicType.STRING_TYPE);
        SeaTunnelRow data = nestedRowData("Alice");
        RowType sinkBuyerRowType =
                RowType.of(
                        new DataType[] {DataTypes.BIGINT(), DataTypes.INT()},
                        new String[] {"id", "name"});
        RowType sinkRowType = nestedPaimonRowType(sinkBuyerRowType);

        SeaTunnelRuntimeException actual =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> RowConverter.reconvert(data, sourceType, tableSchema(sinkRowType)));

        Assertions.assertEquals(
                CommonError.writeRowErrorWithSchemaIncompatibleSchema(
                                "Paimon",
                                "name" + StringUtils.SPACE + "STRING",
                                new DataField(1, "name", DataTypes.STRING()).asSQLString(),
                                sinkBuyerRowType.getFields().get(1).asSQLString())
                        .getMessage(),
                actual.getMessage());
    }

    @Test
    public void seaTunnelToPaimonRejectsNestedRowFieldNameMismatch() {
        SeaTunnelRowType sourceType = nestedRowType(BasicType.STRING_TYPE);
        SeaTunnelRow data = nestedRowData("Alice");
        RowType sinkBuyerRowType =
                RowType.of(
                        new DataType[] {DataTypes.BIGINT(), DataTypes.STRING()},
                        new String[] {"id", "full_name"});
        RowType sinkRowType = nestedPaimonRowType(sinkBuyerRowType);

        SeaTunnelRuntimeException actual =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> RowConverter.reconvert(data, sourceType, tableSchema(sinkRowType)));

        Assertions.assertEquals(
                CommonError.writeRowErrorWithSchemaIncompatibleSchema(
                                "Paimon",
                                "name" + StringUtils.SPACE + "STRING",
                                new DataField(1, "name", DataTypes.STRING()).asSQLString(),
                                sinkBuyerRowType.getFields().get(1).asSQLString())
                        .getMessage(),
                actual.getMessage());
    }

    @Test
    public void seaTunnelToPaimonWithNullNestedRow() {
        SeaTunnelRowType sourceType = nestedRowType(BasicType.STRING_TYPE);
        SeaTunnelRow data = new SeaTunnelRow(new Object[] {1L, null, new BigDecimal("20.50")});
        RowType sinkRowType =
                nestedPaimonRowType(
                        RowType.of(
                                new DataType[] {DataTypes.BIGINT(), DataTypes.STRING()},
                                new String[] {"id", "name"}));

        InternalRow actual = RowConverter.reconvert(data, sourceType, tableSchema(sinkRowType));

        Assertions.assertTrue(actual.isNullAt(1));
    }

    @Test
    public void seaTunnelToPaimonWithNestedRowPrecision() {
        SeaTunnelRowType buyerType =
                new SeaTunnelRowType(
                        new String[] {"created_at", "score"},
                        new SeaTunnelDataType<?>[] {
                            LocalTimeType.LOCAL_DATE_TIME_TYPE, new DecimalType(6, 2)
                        });
        SeaTunnelRowType sourceType =
                new SeaTunnelRowType(
                        new String[] {"order_id", "buyer", "amount"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.LONG_TYPE, buyerType, new DecimalType(10, 2)
                        });
        LocalDateTime createdAt = LocalDateTime.of(2024, 1, 2, 3, 4, 5, 123000000);
        SeaTunnelRow data =
                new SeaTunnelRow(
                        new Object[] {
                            1L,
                            new SeaTunnelRow(new Object[] {createdAt, new BigDecimal("12.34")}),
                            new BigDecimal("20.50")
                        });
        RowType sinkRowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.BIGINT(),
                            RowType.of(
                                    new DataType[] {
                                        DataTypes.TIMESTAMP(3), DataTypes.DECIMAL(8, 4)
                                    },
                                    new String[] {"created_at", "score"}),
                            DataTypes.DECIMAL(10, 2)
                        },
                        new String[] {"order_id", "buyer", "amount"});

        InternalRow actual = RowConverter.reconvert(data, sourceType, tableSchema(sinkRowType));

        InternalRow buyer = actual.getRow(1, 2);
        Assertions.assertEquals(createdAt, buyer.getTimestamp(0, 3).toLocalDateTime());
        Assertions.assertEquals(
                0, new BigDecimal("12.34").compareTo(buyer.getDecimal(1, 8, 4).toBigDecimal()));
    }

    @Test
    public void nestedRowPaimonToSeaTunnel() {
        // Top-level: c_int INT, c_string STRING, c_nested ROW<a INT, b STRING>
        RowType nestedRowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.STRING()},
                        new String[] {"a", "b"});

        RowType topLevelRowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.STRING(), nestedRowType},
                        new String[] {"c_int", "c_string", "c_nested"});

        TableSchema tableSchema =
                new TableSchema(
                        0,
                        TableSchema.newFields(topLevelRowType),
                        topLevelRowType.getFieldCount(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        "");

        // Build nested Paimon row
        BinaryRow nestedBinaryRow = new BinaryRow(2);
        BinaryRowWriter nestedWriter = new BinaryRowWriter(nestedBinaryRow);
        nestedWriter.writeInt(0, 42);
        nestedWriter.writeString(1, BinaryString.fromString("world"));

        // Build top-level Paimon row
        BinaryRow binaryRow = new BinaryRow(3);
        BinaryRowWriter writer = new BinaryRowWriter(binaryRow);
        writer.writeInt(0, 1);
        writer.writeString(1, BinaryString.fromString("hello"));
        writer.writeRow(2, nestedBinaryRow, new InternalRowSerializer(nestedRowType));

        // SeaTunnel types
        SeaTunnelRowType seaTunnelNestedType =
                new SeaTunnelRowType(
                        new String[] {"a", "b"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        SeaTunnelRowType seaTunnelTopLevelType =
                new SeaTunnelRowType(
                        new String[] {"c_int", "c_string", "c_nested"},
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE, BasicType.STRING_TYPE, seaTunnelNestedType
                        });

        // Convert Paimon to SeaTunnel
        SeaTunnelRow result = RowConverter.convert(binaryRow, seaTunnelTopLevelType, tableSchema);

        Assertions.assertEquals(1, result.getField(0));
        Assertions.assertEquals("hello", result.getField(1));
        SeaTunnelRow nestedResult = (SeaTunnelRow) result.getField(2);
        Assertions.assertEquals(42, nestedResult.getField(0));
        Assertions.assertEquals("world", nestedResult.getField(1));
    }

    @Test
    public void nestedRowSeaTunnelToPaimon() {
        // Top-level: c_int INT, c_string STRING, c_nested ROW<a INT, b STRING>
        RowType nestedRowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.STRING()},
                        new String[] {"a", "b"});

        RowType topLevelRowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.STRING(), nestedRowType},
                        new String[] {"c_int", "c_string", "c_nested"});

        TableSchema tableSchema =
                new TableSchema(
                        0,
                        TableSchema.newFields(topLevelRowType),
                        topLevelRowType.getFieldCount(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        "");

        // SeaTunnel types
        SeaTunnelRowType seaTunnelNestedType =
                new SeaTunnelRowType(
                        new String[] {"a", "b"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        SeaTunnelRowType seaTunnelTopLevelType =
                new SeaTunnelRowType(
                        new String[] {"c_int", "c_string", "c_nested"},
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE, BasicType.STRING_TYPE, seaTunnelNestedType
                        });

        SeaTunnelRow nestedRow = new SeaTunnelRow(new Object[] {42, "world"});
        SeaTunnelRow topLevelRow = new SeaTunnelRow(new Object[] {1, "hello", nestedRow});

        // Convert SeaTunnel to Paimon (would throw before fix due to field count mismatch)
        InternalRow result =
                RowConverter.reconvert(topLevelRow, seaTunnelTopLevelType, tableSchema);

        Assertions.assertEquals(1, result.getInt(0));
        Assertions.assertEquals("hello", result.getString(1).toString());
        InternalRow nestedResult = result.getRow(2, 2);
        Assertions.assertEquals(42, nestedResult.getInt(0));
        Assertions.assertEquals("world", nestedResult.getString(1).toString());
    }

    @Test
    public void seaTunnelToPaimonAlignsReorderedColumnsByFieldName() {
        SeaTunnelRowType sourceType =
                new SeaTunnelRowType(
                        new String[] {
                            "id", "ori_bank_req_date", "amount", "created_at", "tags", "attrs", "dt"
                        },
                        new SeaTunnelDataType<?>[] {
                            BasicType.LONG_TYPE,
                            BasicType.STRING_TYPE,
                            new DecimalType(10, 2),
                            LocalTimeType.LOCAL_DATE_TIME_TYPE,
                            ArrayType.STRING_ARRAY_TYPE,
                            new MapType<>(BasicType.STRING_TYPE, BasicType.INT_TYPE),
                            BasicType.STRING_TYPE
                        });
        RowType sinkRowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.BIGINT(),
                            DataTypes.STRING(),
                            DataTypes.DECIMAL(10, 2),
                            DataTypes.TIMESTAMP(6),
                            DataTypes.STRING(),
                            DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()),
                            DataTypes.ARRAY(DataTypes.STRING())
                        },
                        new String[] {
                            "id", "dt", "amount", "created_at", "ori_bank_req_date", "attrs", "tags"
                        });

        LocalDateTime createdAt = LocalDateTime.of(2026, 5, 25, 10, 14, 31, 123_456_000);
        SeaTunnelRow sourceRow =
                new SeaTunnelRow(
                        new Object[] {
                            1L,
                            null,
                            new BigDecimal("123.45"),
                            createdAt,
                            new String[] {"vip", "cn"},
                            Collections.singletonMap("k", 7),
                            "2026-05-25"
                        });
        sourceRow.setRowKind(org.apache.seatunnel.api.table.type.RowKind.UPDATE_AFTER);
        sourceRow.setTableId("db.tbl");

        InternalRow actual =
                RowConverter.reconvert(sourceRow, sourceType, tableSchema(sinkRowType));

        Assertions.assertEquals(org.apache.paimon.types.RowKind.UPDATE_AFTER, actual.getRowKind());
        Assertions.assertEquals(1L, actual.getLong(0));
        Assertions.assertEquals("2026-05-25", actual.getString(1).toString());
        Assertions.assertEquals(
                new BigDecimal("123.45"), actual.getDecimal(2, 10, 2).toBigDecimal());
        Assertions.assertEquals(createdAt, actual.getTimestamp(3, 6).toLocalDateTime());
        Assertions.assertTrue(actual.isNullAt(4));
        Assertions.assertEquals("k", actual.getMap(5).keyArray().getString(0).toString());
        Assertions.assertEquals(7, actual.getMap(5).valueArray().getInt(0));
        Assertions.assertEquals("vip", actual.getArray(6).getString(0).toString());
        Assertions.assertEquals("cn", actual.getArray(6).getString(1).toString());
    }

    @Test
    public void seaTunnelToPaimonAlignsReorderedNestedRowFieldsByFieldName() {
        SeaTunnelRowType sourceBuyerType =
                new SeaTunnelRowType(
                        new String[] {"name", "id"},
                        new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE, BasicType.LONG_TYPE});
        SeaTunnelRowType sourceType =
                new SeaTunnelRowType(
                        new String[] {"buyer", "order_id"},
                        new SeaTunnelDataType<?>[] {sourceBuyerType, BasicType.LONG_TYPE});
        RowType sinkBuyerType =
                RowType.of(
                        new DataType[] {DataTypes.BIGINT(), DataTypes.STRING()},
                        new String[] {"id", "name"});
        RowType sinkRowType =
                RowType.of(
                        new DataType[] {DataTypes.BIGINT(), sinkBuyerType},
                        new String[] {"order_id", "buyer"});

        SeaTunnelRow sourceRow =
                new SeaTunnelRow(
                        new Object[] {new SeaTunnelRow(new Object[] {"Alice", 1001L}), 1L});

        InternalRow actual =
                RowConverter.reconvert(sourceRow, sourceType, tableSchema(sinkRowType));

        Assertions.assertEquals(1L, actual.getLong(0));
        InternalRow buyer = actual.getRow(1, 2);
        Assertions.assertEquals(1001L, buyer.getLong(0));
        Assertions.assertEquals("Alice", buyer.getString(1).toString());
    }

    @Test
    public void seaTunnelToPaimonRejectsTypeMismatchOnReorderedColumnWithCommon30() {
        SeaTunnelRowType sourceType =
                new SeaTunnelRowType(
                        new String[] {"id", "amt", "dt"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.LONG_TYPE, BasicType.STRING_TYPE, BasicType.STRING_TYPE
                        });
        RowType sinkRowType =
                RowType.of(
                        new DataType[] {DataTypes.BIGINT(), DataTypes.STRING(), DataTypes.BIGINT()},
                        new String[] {"id", "dt", "amt"});
        SeaTunnelRow sourceRow = new SeaTunnelRow(new Object[] {1L, "100", "2026-05-25"});

        SeaTunnelRuntimeException actual =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () ->
                                RowConverter.reconvert(
                                        sourceRow, sourceType, tableSchema(sinkRowType)));

        Assertions.assertEquals(
                CommonError.writeRowErrorWithSchemaIncompatibleSchema(
                                "Paimon",
                                "amt" + StringUtils.SPACE + "STRING",
                                new DataField(2, "amt", DataTypes.STRING()).asSQLString(),
                                sinkRowType.getFields().get(2).asSQLString())
                        .getMessage(),
                actual.getMessage());
    }

    @Test
    public void seaTunnelToPaimonRejectsMissingSinkFieldEvenWhenValuesAreNull() {
        SeaTunnelRowType sourceType =
                new SeaTunnelRowType(
                        new String[] {"id", "col_a"},
                        new SeaTunnelDataType<?>[] {BasicType.LONG_TYPE, BasicType.STRING_TYPE});
        RowType sinkRowType =
                RowType.of(
                        new DataType[] {DataTypes.BIGINT(), DataTypes.STRING()},
                        new String[] {"id", "col_b"});
        SeaTunnelRow sourceRow = new SeaTunnelRow(new Object[] {1L, null});

        SeaTunnelRuntimeException actual =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () ->
                                RowConverter.reconvert(
                                        sourceRow, sourceType, tableSchema(sinkRowType)));

        Assertions.assertEquals(
                CommonError.writeRowErrorWithSchemaIncompatibleSchema(
                                "Paimon",
                                "col_a" + StringUtils.SPACE + "STRING",
                                new DataField(1, "col_a", DataTypes.STRING()).asSQLString(),
                                sinkRowType.getFields().get(1).asSQLString())
                        .getMessage(),
                actual.getMessage());
    }

    @Test
    public void seaTunnelToPaimonReportsUnmatchedFieldsWhenReorderedSchemaHasMissingField() {
        SeaTunnelRowType sourceType =
                new SeaTunnelRowType(
                        new String[] {"col_a", "id", "dt"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.STRING_TYPE, BasicType.LONG_TYPE, BasicType.STRING_TYPE
                        });
        RowType sinkRowType =
                RowType.of(
                        new DataType[] {DataTypes.STRING(), DataTypes.BIGINT(), DataTypes.STRING()},
                        new String[] {"dt", "id", "col_b"});
        SeaTunnelRow sourceRow = new SeaTunnelRow(new Object[] {"v", 1L, "2026-05-25"});

        SeaTunnelRuntimeException actual =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () ->
                                RowConverter.reconvert(
                                        sourceRow, sourceType, tableSchema(sinkRowType)));

        Assertions.assertEquals(
                CommonError.writeRowErrorWithSchemaIncompatibleSchema(
                                "Paimon",
                                "col_a" + StringUtils.SPACE + "STRING",
                                new DataField(0, "col_a", DataTypes.STRING()).asSQLString(),
                                sinkRowType.getFields().get(2).asSQLString())
                        .getMessage(),
                actual.getMessage());
    }

    @Test
    public void seaTunnelToPaimonRejectsMissingNestedSinkFieldWhenParentRowIsNull() {
        SeaTunnelRowType sourceAddrType =
                new SeaTunnelRowType(
                        new String[] {"city", "postcode"},
                        new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE, BasicType.INT_TYPE});
        SeaTunnelRowType sourceType =
                new SeaTunnelRowType(
                        new String[] {"addr", "name"},
                        new SeaTunnelDataType<?>[] {sourceAddrType, BasicType.STRING_TYPE});
        RowType sinkAddrType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.STRING()},
                        new String[] {"state", "city"});
        RowType sinkRowType =
                RowType.of(
                        new DataType[] {DataTypes.STRING(), sinkAddrType},
                        new String[] {"name", "addr"});

        SeaTunnelRow nullAddrRow = new SeaTunnelRow(new Object[] {null, "Jane"});
        SeaTunnelRow nonNullAddrRow =
                new SeaTunnelRow(
                        new Object[] {new SeaTunnelRow(new Object[] {"NYC", 10001}), "Jane"});

        String expectedMessage =
                CommonError.writeRowErrorWithSchemaIncompatibleSchema(
                                "Paimon",
                                "postcode" + StringUtils.SPACE + "INT",
                                new DataField(1, "postcode", DataTypes.INT()).asSQLString(),
                                sinkAddrType.getFields().get(0).asSQLString())
                        .getMessage();

        SeaTunnelRuntimeException nullAddrEx =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () ->
                                RowConverter.reconvert(
                                        nullAddrRow, sourceType, tableSchema(sinkRowType)));
        SeaTunnelRuntimeException nonNullAddrEx =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () ->
                                RowConverter.reconvert(
                                        nonNullAddrRow, sourceType, tableSchema(sinkRowType)));

        Assertions.assertEquals(expectedMessage, nullAddrEx.getMessage());
        Assertions.assertEquals(expectedMessage, nonNullAddrEx.getMessage());
    }

    @Test
    public void seaTunnelToPaimonRejectsIncompatibleNestedFieldTypeWhenParentRowIsNull() {
        SeaTunnelRowType sourceAddrType =
                new SeaTunnelRowType(
                        new String[] {"city", "state"},
                        new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE, BasicType.STRING_TYPE});
        SeaTunnelRowType sourceType =
                new SeaTunnelRowType(
                        new String[] {"addr", "name"},
                        new SeaTunnelDataType<?>[] {sourceAddrType, BasicType.STRING_TYPE});
        RowType sinkAddrType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.STRING()},
                        new String[] {"state", "city"});
        RowType sinkRowType =
                RowType.of(
                        new DataType[] {DataTypes.STRING(), sinkAddrType},
                        new String[] {"name", "addr"});
        TableSchema sinkSchema = tableSchema(sinkRowType);

        SeaTunnelRow nullAddrRow = new SeaTunnelRow(new Object[] {null, "Jane"});
        SeaTunnelRow nonNullAddrRow =
                new SeaTunnelRow(
                        new Object[] {new SeaTunnelRow(new Object[] {"NY", "100"}), "Jane"});

        String expectedMessage =
                CommonError.writeRowErrorWithSchemaIncompatibleSchema(
                                "Paimon",
                                "state" + StringUtils.SPACE + "STRING",
                                new DataField(0, "state", DataTypes.STRING()).asSQLString(),
                                sinkAddrType.getFields().get(0).asSQLString())
                        .getMessage();

        SeaTunnelRuntimeException resolveEx =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> RowConverter.resolveFieldMapping(sourceType, sinkSchema));
        SeaTunnelRuntimeException nullAddrEx =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> RowConverter.reconvert(nullAddrRow, sourceType, sinkSchema));
        SeaTunnelRuntimeException nonNullAddrEx =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> RowConverter.reconvert(nonNullAddrRow, sourceType, sinkSchema));

        Assertions.assertEquals(expectedMessage, resolveEx.getMessage());
        Assertions.assertEquals(expectedMessage, nullAddrEx.getMessage());
        Assertions.assertEquals(expectedMessage, nonNullAddrEx.getMessage());

        // Also reject incompatible nested DECIMAL precision/scale when parent ROW is null
        SeaTunnelRowType sourceDecimalRowType =
                new SeaTunnelRowType(
                        new String[] {"amount"},
                        new SeaTunnelDataType<?>[] {new DecimalType(30, 8)});
        SeaTunnelRowType sourceWithDecimalRow =
                new SeaTunnelRowType(
                        new String[] {"detail", "name"},
                        new SeaTunnelDataType<?>[] {sourceDecimalRowType, BasicType.STRING_TYPE});
        RowType sinkDecimalRowType =
                RowType.of(new DataType[] {DataTypes.DECIMAL(10, 2)}, new String[] {"amount"});
        TableSchema sinkWithDecimalRow =
                tableSchema(
                        RowType.of(
                                new DataType[] {DataTypes.STRING(), sinkDecimalRowType},
                                new String[] {"name", "detail"}));

        SeaTunnelRuntimeException decimalEx =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () ->
                                RowConverter.reconvert(
                                        new SeaTunnelRow(new Object[] {null, "Jane"}),
                                        sourceWithDecimalRow,
                                        sinkWithDecimalRow));
        Assertions.assertEquals(
                CommonError.writeRowErrorWithSchemaIncompatibleSchema(
                                "Paimon",
                                "amount" + StringUtils.SPACE + "DECIMAL",
                                new DataField(0, "amount", DataTypes.DECIMAL(30, 8)).asSQLString(),
                                sinkDecimalRowType.getFields().get(0).asSQLString())
                        .getMessage(),
                decimalEx.getMessage());
    }

    @Test
    public void
            seaTunnelToPaimonRejectsNestedFieldCountMismatchAndDeeplyNestedMissingFieldWhenNull() {
        SeaTunnelRowType sourceAddrType =
                new SeaTunnelRowType(
                        new String[] {"city", "postcode"},
                        new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE, BasicType.INT_TYPE});
        SeaTunnelRowType sourceType =
                new SeaTunnelRowType(
                        new String[] {"addr", "name"},
                        new SeaTunnelDataType<?>[] {sourceAddrType, BasicType.STRING_TYPE});
        RowType sinkSingleFieldAddr =
                RowType.of(new DataType[] {DataTypes.INT()}, new String[] {"state"});
        RowType sinkCountMismatchRowType =
                RowType.of(
                        new DataType[] {DataTypes.STRING(), sinkSingleFieldAddr},
                        new String[] {"name", "addr"});

        SeaTunnelRuntimeException countMismatchEx =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () ->
                                RowConverter.reconvert(
                                        new SeaTunnelRow(new Object[] {null, "Jane"}),
                                        sourceType,
                                        tableSchema(sinkCountMismatchRowType)));
        Assertions.assertEquals(
                CommonError.writeRowErrorWithFieldsCountNotMatch("Paimon", 2, 1).getMessage(),
                countMismatchEx.getMessage());

        SeaTunnelRowType sourceOuterType =
                new SeaTunnelRowType(
                        new String[] {"inner"}, new SeaTunnelDataType<?>[] {sourceAddrType});
        SeaTunnelRowType deepSourceType =
                new SeaTunnelRowType(
                        new String[] {"outer", "name"},
                        new SeaTunnelDataType<?>[] {sourceOuterType, BasicType.STRING_TYPE});
        RowType sinkInnerType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.STRING()},
                        new String[] {"state", "city"});
        RowType sinkOuterType = RowType.of(new DataType[] {sinkInnerType}, new String[] {"inner"});
        RowType deepSinkRowType =
                RowType.of(
                        new DataType[] {DataTypes.STRING(), sinkOuterType},
                        new String[] {"name", "outer"});

        SeaTunnelRuntimeException deepMissingEx =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () ->
                                RowConverter.reconvert(
                                        new SeaTunnelRow(new Object[] {null, "Jane"}),
                                        deepSourceType,
                                        tableSchema(deepSinkRowType)));
        Assertions.assertEquals(
                CommonError.writeRowErrorWithSchemaIncompatibleSchema(
                                "Paimon",
                                "postcode" + StringUtils.SPACE + "INT",
                                new DataField(1, "postcode", DataTypes.INT()).asSQLString(),
                                sinkInnerType.getFields().get(0).asSQLString())
                        .getMessage(),
                deepMissingEx.getMessage());
    }

    @Test
    public void seaTunnelToPaimonAllowsNullReorderedNestedRowWhenNestedFieldsMatch() {
        SeaTunnelRowType sourceAddrType =
                new SeaTunnelRowType(
                        new String[] {"city", "state"},
                        new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE, BasicType.INT_TYPE});
        SeaTunnelRowType sourceType =
                new SeaTunnelRowType(
                        new String[] {"addr", "name"},
                        new SeaTunnelDataType<?>[] {sourceAddrType, BasicType.STRING_TYPE});
        RowType sinkAddrType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.STRING()},
                        new String[] {"state", "city"});
        RowType sinkRowType =
                RowType.of(
                        new DataType[] {DataTypes.STRING(), sinkAddrType},
                        new String[] {"name", "addr"});

        InternalRow actual =
                RowConverter.reconvert(
                        new SeaTunnelRow(new Object[] {null, "Jane"}),
                        sourceType,
                        tableSchema(sinkRowType));

        Assertions.assertEquals("Jane", actual.getString(0).toString());
        Assertions.assertTrue(actual.isNullAt(1));
    }

    @Test
    public void seaTunnelToPaimonReusesCachedFieldMappingAcrossRows() {
        SeaTunnelRowType sourceBuyerType =
                new SeaTunnelRowType(
                        new String[] {"name", "id"},
                        new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE, BasicType.LONG_TYPE});
        SeaTunnelRowType sourceType =
                new SeaTunnelRowType(
                        new String[] {"second_label", "buyer", "first_label", "order_id"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.STRING_TYPE,
                            sourceBuyerType,
                            BasicType.STRING_TYPE,
                            BasicType.LONG_TYPE
                        });
        RowType sinkBuyerType =
                RowType.of(
                        new DataType[] {DataTypes.BIGINT(), DataTypes.STRING()},
                        new String[] {"id", "name"});
        TableSchema sinkSchema =
                tableSchema(
                        RowType.of(
                                new DataType[] {
                                    DataTypes.BIGINT(),
                                    DataTypes.STRING(),
                                    DataTypes.STRING(),
                                    sinkBuyerType
                                },
                                new String[] {"order_id", "first_label", "second_label", "buyer"}));

        RowConverter.FieldMapping mapping =
                RowConverter.resolveFieldMapping(sourceType, sinkSchema);

        InternalRow first =
                RowConverter.reconvert(
                        new SeaTunnelRow(
                                new Object[] {
                                    "second-1",
                                    new SeaTunnelRow(new Object[] {"Alice", 1001L}),
                                    "first-1",
                                    1L
                                }),
                        sourceType,
                        sinkSchema,
                        mapping);
        InternalRow second =
                RowConverter.reconvert(
                        new SeaTunnelRow(new Object[] {"second-2", null, "first-2", 2L}),
                        sourceType,
                        sinkSchema,
                        mapping);

        Assertions.assertEquals(1L, first.getLong(0));
        Assertions.assertEquals("first-1", first.getString(1).toString());
        Assertions.assertEquals("second-1", first.getString(2).toString());
        Assertions.assertEquals(1001L, first.getRow(3, 2).getLong(0));
        Assertions.assertEquals("Alice", first.getRow(3, 2).getString(1).toString());

        Assertions.assertEquals(2L, second.getLong(0));
        Assertions.assertEquals("first-2", second.getString(1).toString());
        Assertions.assertEquals("second-2", second.getString(2).toString());
        Assertions.assertTrue(second.isNullAt(3));

        // Aligned schemas with no nested ROW reuse the shared identity mapping
        SeaTunnelRowType alignedType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new SeaTunnelDataType<?>[] {BasicType.LONG_TYPE, BasicType.STRING_TYPE});
        TableSchema alignedSinkSchema =
                tableSchema(
                        RowType.of(
                                new DataType[] {DataTypes.BIGINT(), DataTypes.STRING()},
                                new String[] {"id", "name"}));
        Assertions.assertSame(
                RowConverter.resolveFieldMapping(alignedType, alignedSinkSchema),
                RowConverter.resolveFieldMapping(alignedType, alignedSinkSchema));
    }

    @Test
    public void paimonToSeaTunnelPreservesTimestampTzSubMillisecondPrecision() {
        RowType nestedPaimonType =
                RowType.of(
                        new DataType[] {DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)},
                        new String[] {"nested_ts"});
        RowType paimonRowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6),
                            DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9),
                            DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6),
                            DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3),
                            nestedPaimonType,
                            DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)
                        },
                        new String[] {
                            "ts_micros",
                            "ts_nanos",
                            "ts_pre_epoch",
                            "ts_millis",
                            "nested_row",
                            "ts_null"
                        });
        TableSchema paimonTableSchema = tableSchema(paimonRowType);
        SeaTunnelRowType nestedSeaTunnelType =
                new SeaTunnelRowType(
                        new String[] {"nested_ts"},
                        new SeaTunnelDataType<?>[] {LocalTimeType.OFFSET_DATE_TIME_TYPE});
        SeaTunnelRowType seaTunnelType =
                new SeaTunnelRowType(
                        new String[] {
                            "ts_micros",
                            "ts_nanos",
                            "ts_pre_epoch",
                            "ts_millis",
                            "nested_row",
                            "ts_null"
                        },
                        new SeaTunnelDataType<?>[] {
                            LocalTimeType.OFFSET_DATE_TIME_TYPE,
                            LocalTimeType.OFFSET_DATE_TIME_TYPE,
                            LocalTimeType.OFFSET_DATE_TIME_TYPE,
                            LocalTimeType.OFFSET_DATE_TIME_TYPE,
                            nestedSeaTunnelType,
                            LocalTimeType.OFFSET_DATE_TIME_TYPE
                        });

        OffsetDateTime micros =
                OffsetDateTime.of(2024, 2, 29, 0, 0, 0, 123_456_000, ZoneOffset.UTC);
        OffsetDateTime nanos = OffsetDateTime.of(2024, 2, 29, 0, 0, 0, 123_456_789, ZoneOffset.UTC);
        OffsetDateTime preEpoch =
                OffsetDateTime.of(1969, 12, 31, 23, 59, 59, 123_456_000, ZoneOffset.UTC);
        OffsetDateTime millis =
                OffsetDateTime.of(2024, 2, 29, 0, 0, 0, 123_000_000, ZoneOffset.UTC);
        OffsetDateTime nested = OffsetDateTime.of(2025, 1, 2, 3, 4, 5, 654_321_000, ZoneOffset.UTC);

        SeaTunnelRow inputRow =
                new SeaTunnelRow(
                        new Object[] {
                            micros,
                            nanos,
                            preEpoch,
                            millis,
                            new SeaTunnelRow(new Object[] {nested}),
                            null
                        });

        InternalRow written = RowConverter.reconvert(inputRow, seaTunnelType, paimonTableSchema);
        SeaTunnelRow readBack = RowConverter.convert(written, seaTunnelType, paimonTableSchema);

        Assertions.assertEquals(micros, readBack.getField(0));
        Assertions.assertEquals(nanos, readBack.getField(1));
        Assertions.assertEquals(preEpoch, readBack.getField(2));
        Assertions.assertEquals(millis, readBack.getField(3));
        Assertions.assertEquals(nested, ((SeaTunnelRow) readBack.getField(4)).getField(0));
        Assertions.assertNull(readBack.getField(5));
    }

    @Test
    public void paimonFileStoreTablePreservesTimestampTzMicrosForParquetAndAvro(
            @TempDir Path tempDir) throws Exception {
        OffsetDateTime expected =
                OffsetDateTime.of(2024, 2, 29, 0, 0, 0, 123_456_000, ZoneOffset.UTC);
        SeaTunnelRowType seaTunnelType =
                new SeaTunnelRowType(
                        new String[] {"ts_ltz"},
                        new SeaTunnelDataType<?>[] {LocalTimeType.OFFSET_DATE_TIME_TYPE});

        for (String format : Arrays.asList("parquet", "avro")) {
            Path warehouse = tempDir.resolve("warehouse_" + format);
            Options options = new Options();
            options.set("warehouse", warehouse.toUri().toString());
            try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
                catalog.createDatabase("test_db", true);
                Identifier id = Identifier.create("test_db", "ts_table");
                Schema schema =
                        Schema.newBuilder()
                                .column("ts_ltz", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6))
                                .option("file.format", format)
                                .build();
                catalog.createTable(id, schema, false);
                FileStoreTable table = (FileStoreTable) catalog.getTable(id);

                BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
                try (BatchTableWrite write = writeBuilder.newWrite();
                        BatchTableCommit commit = writeBuilder.newCommit()) {
                    write.write(GenericRow.of(Timestamp.fromInstant(expected.toInstant())));
                    commit.commit(write.prepareCommit());
                }

                ReadBuilder readBuilder = table.newReadBuilder();
                List<SeaTunnelRow> actualRows = new java.util.ArrayList<>();
                try (RecordReader<InternalRow> reader =
                                readBuilder.newRead().createReader(readBuilder.newScan().plan());
                        RecordReaderIterator<InternalRow> iterator =
                                new RecordReaderIterator<>(reader)) {
                    while (iterator.hasNext()) {
                        actualRows.add(
                                RowConverter.convert(
                                        iterator.next(), seaTunnelType, table.schema()));
                    }
                }

                Assertions.assertEquals(1, actualRows.size(), "format=" + format);
                Assertions.assertEquals(
                        expected, actualRows.get(0).getField(0), "format=" + format);
            }
        }
    }

    private static SeaTunnelRowType nestedRowType(SeaTunnelDataType<?> buyerNameType) {
        SeaTunnelRowType buyerType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new SeaTunnelDataType<?>[] {BasicType.LONG_TYPE, buyerNameType});
        return new SeaTunnelRowType(
                new String[] {"order_id", "buyer", "amount"},
                new SeaTunnelDataType<?>[] {
                    BasicType.LONG_TYPE, buyerType, new DecimalType(10, 2)
                });
    }

    private static SeaTunnelRow nestedRowData(String buyerName) {
        return new SeaTunnelRow(
                new Object[] {
                    1L, new SeaTunnelRow(new Object[] {1001L, buyerName}), new BigDecimal("20.50")
                });
    }

    private static RowType nestedPaimonRowType(RowType buyerType) {
        return RowType.of(
                new DataType[] {DataTypes.BIGINT(), buyerType, DataTypes.DECIMAL(10, 2)},
                new String[] {"order_id", "buyer", "amount"});
    }

    private static TableSchema tableSchema(RowType rowType) {
        return new TableSchema(
                0,
                TableSchema.newFields(rowType),
                rowType.getFieldCount(),
                Collections.emptyList(),
                Collections.emptyList(),
                Collections.emptyMap(),
                "");
    }
}
