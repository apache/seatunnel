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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.sybase;

import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.converter.BasicTypeDefine;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.common.exception.CommonErrorCode;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.Calendar;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Container-free tests for the Sybase dialect, factory, type converter and row converter. */
class SybaseDialectTest {

    private static Column convert(String type) {
        return SybaseTypeConverter.INSTANCE.convert(
                BasicTypeDefine.builder().name("c").columnType(type).dataType(type).build());
    }

    @Test
    void testFactoryAcceptsSybaseUrls() {
        SybaseDialectFactory factory = new SybaseDialectFactory();
        Assertions.assertTrue(factory.acceptsURL("jdbc:jtds:sybase://localhost:5000/db"));
        Assertions.assertTrue(factory.acceptsURL("jdbc:sybase:Tds:localhost:5000/db"));
        Assertions.assertFalse(factory.acceptsURL("jdbc:jtds:sqlserver://localhost:1433/db"));
        Assertions.assertFalse(factory.acceptsURL("jdbc:mysql://localhost:3306/db"));
        Assertions.assertTrue(factory.create() instanceof SybaseDialect);
    }

    @Test
    void testQuoteIdentifier() {
        SybaseDialect dialect = new SybaseDialect();
        Assertions.assertEquals("\"t\"", dialect.quoteIdentifier("t"));
        Assertions.assertEquals("\"db\".\"dbo\".\"t\"", dialect.quoteIdentifier("db.dbo.t"));
        Assertions.assertEquals("\"db\"", dialect.quoteDatabaseIdentifier("db"));
        Assertions.assertEquals(
                "\"db\".\"dbo\".\"t\"", dialect.tableIdentifier(TablePath.of("db", "dbo", "t")));
        Assertions.assertFalse(
                dialect.getUpsertStatement("db", "t", new String[] {"a"}, new String[] {"a"})
                        .isPresent());
    }

    @Test
    void testSinkStatements() {
        SybaseDialect dialect = new SybaseDialect();
        String[] fields = {"ID", "NAME"};
        String[] keys = {"ID"};
        Assertions.assertEquals(
                "INSERT INTO \"master\".\"dbo\".\"t\" (\"ID\", \"NAME\") VALUES (:ID, :NAME)",
                dialect.getInsertIntoStatement("master", "dbo.t", fields));
        Assertions.assertEquals(
                "UPDATE \"master\".\"dbo\".\"t\" SET \"NAME\" = :NAME WHERE \"ID\" = :ID",
                dialect.getUpdateStatement("master", "dbo.t", fields, keys, false));
        Assertions.assertEquals(
                "DELETE FROM \"master\".\"dbo\".\"t\" WHERE \"ID\" = :ID",
                dialect.getDeleteStatement("master", "dbo.t", keys));
        Assertions.assertEquals(
                "SELECT 1 FROM \"master\".\"dbo\".\"t\" WHERE \"ID\" = :ID",
                dialect.getRowExistsStatement("master", "dbo.t", keys));
        Assertions.assertFalse(
                dialect.getUpsertStatement("master", "dbo.t", fields, keys).isPresent());
    }

    @Test
    void testTypeMapping() {
        Assertions.assertEquals(BasicType.BOOLEAN_TYPE, convert("BIT").getDataType());
        Assertions.assertEquals(BasicType.SHORT_TYPE, convert("TINYINT").getDataType());
        Assertions.assertEquals(BasicType.SHORT_TYPE, convert("SMALLINT").getDataType());
        Assertions.assertEquals(BasicType.INT_TYPE, convert("INT").getDataType());
        Assertions.assertEquals(BasicType.INT_TYPE, convert("INT IDENTITY").getDataType());
        Assertions.assertEquals(BasicType.LONG_TYPE, convert("BIGINT").getDataType());
        Assertions.assertEquals(BasicType.FLOAT_TYPE, convert("REAL").getDataType());
        Assertions.assertEquals(BasicType.DOUBLE_TYPE, convert("FLOAT").getDataType());
        Assertions.assertEquals(BasicType.STRING_TYPE, convert("VARCHAR").getDataType());
        Assertions.assertEquals(BasicType.STRING_TYPE, convert("TEXT").getDataType());
        Assertions.assertEquals(LocalTimeType.LOCAL_DATE_TYPE, convert("DATE").getDataType());
        Assertions.assertEquals(LocalTimeType.LOCAL_TIME_TYPE, convert("TIME").getDataType());
        Assertions.assertEquals(
                LocalTimeType.LOCAL_DATE_TIME_TYPE, convert("DATETIME").getDataType());
        Assertions.assertEquals(
                LocalTimeType.LOCAL_DATE_TIME_TYPE, convert("SMALLDATETIME").getDataType());
        Assertions.assertEquals(SqlType.DECIMAL, convert("MONEY").getDataType().getSqlType());
        Assertions.assertEquals(SqlType.DECIMAL, convert("SMALLMONEY").getDataType().getSqlType());
        Assertions.assertTrue(convert("MONEY").getDataType() instanceof DecimalType);
    }

    @Test
    void testUnsupportedTypeFailsFast() {
        String[] unsupportedTypes = {
            "BINARY",
            "VARBINARY",
            "IMAGE",
            "UNICHAR",
            "UNIVARCHAR",
            "UNITEXT",
            "UNSIGNED TINYINT",
            "UNSIGNED SMALLINT",
            "UNSIGNED INT",
            "UNSIGNED BIGINT",
            "BIGDATETIME",
            "BIGTIME",
            "TIMESTAMP"
        };
        for (String type : unsupportedTypes) {
            SeaTunnelRuntimeException exception =
                    Assertions.assertThrows(
                            SeaTunnelRuntimeException.class, () -> convert(type), type);
            Assertions.assertEquals(
                    CommonErrorCode.CONVERT_TO_SEATUNNEL_TYPE_ERROR_SIMPLE,
                    exception.getSeaTunnelErrorCode(),
                    type);
            Assertions.assertTrue(exception.getMessage().contains(type), exception.getMessage());
        }
    }

    @Test
    void testRowConverterReadsTimestampAsWallClock() throws SQLException {
        LocalDateTime expected = LocalDateTime.of(2026, 1, 2, 3, 4, 5);
        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "ts",
                                        LocalTimeType.LOCAL_DATE_TIME_TYPE,
                                        0L,
                                        true,
                                        null,
                                        null))
                        .build();
        SybaseJdbcRowConverter converter = new SybaseJdbcRowConverter();

        // Simulates jTDS: no typed JDBC 4.2 getter, and the UTC-calendar overload yields an
        // instant that renders shifted when the JVM timezone is not UTC.
        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(1, LocalDateTime.class)).thenThrow(new AbstractMethodError());
        when(rs.getTimestamp(eq(1), any(Calendar.class)))
                .thenReturn(Timestamp.valueOf(expected.plusHours(8)));
        when(rs.getTimestamp(1)).thenReturn(Timestamp.valueOf(expected));
        Assertions.assertEquals(expected, converter.toInternal(rs, schema).getField(0));

        ResultSet nullRs = mock(ResultSet.class);
        when(nullRs.getTimestamp(1)).thenReturn(null);
        Assertions.assertNull(converter.toInternal(nullRs, schema).getField(0));
    }
}
