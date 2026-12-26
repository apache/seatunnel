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

package org.apache.seatunnel.connectors.seatunnel.databend.util;

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.databend.exception.DatabendConnectorException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.databend.jdbc.DatabendConnection;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Locale;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Covers how a Databend BINARY value crosses databend-jdbc 0.3.7, which carries it as hex text in
 * both directions: the reader gets text such as "00FF10" from getObject, and the sink has to send
 * hex text because the driver sends a byte[] parameter as the raw bytes.
 */
public class DatabendUtilTest {

    @Test
    public void everyByteValueRoundTripsThroughUpperCaseHex() {
        byte[] all = new byte[256];
        for (int i = 0; i < all.length; i++) {
            all[i] = (byte) i;
        }
        String hex = DatabendUtil.toHex(all);
        Assertions.assertEquals(512, hex.length());
        Assertions.assertEquals(hex.toUpperCase(Locale.ROOT), hex);
        Assertions.assertTrue(hex.startsWith("000102"));
        Assertions.assertTrue(hex.endsWith("FDFEFF"));
        Assertions.assertArrayEquals(all, DatabendUtil.fromHex(hex));
        Assertions.assertEquals("", DatabendUtil.toHex(new byte[0]));
    }

    @Test
    public void hexInEitherCaseDecodes() {
        byte[] cafe = {(byte) 0xCA, (byte) 0xFE};
        Assertions.assertArrayEquals(cafe, DatabendUtil.fromHex("CAFE"));
        Assertions.assertArrayEquals(cafe, DatabendUtil.fromHex("cafe"));
        Assertions.assertArrayEquals(new byte[0], DatabendUtil.fromHex(""));
    }

    @Test
    public void textThatIsNotHexIsRejected() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> DatabendUtil.fromHex("ABC"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> DatabendUtil.fromHex("0G"));
        // Character.digit would accept these ARABIC-INDIC digits as 3 and 4.
        Assertions.assertThrows(IllegalArgumentException.class, () -> DatabendUtil.fromHex("٣٤"));
    }

    @Test
    public void aBinaryColumnIsReadFromTheDriverHexText() throws Exception {
        ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getObject(1)).thenReturn("00FF10");
        when(resultSet.getObject(2)).thenReturn(null);
        when(resultSet.getObject(3)).thenReturn("");
        when(resultSet.getObject(4)).thenReturn(new byte[] {7});

        Assertions.assertArrayEquals(
                new byte[] {0x00, (byte) 0xFF, 0x10}, DatabendUtil.readBinary(resultSet, 1));
        Assertions.assertNull(DatabendUtil.readBinary(resultSet, 2));
        Assertions.assertArrayEquals(new byte[0], DatabendUtil.readBinary(resultSet, 3));
        Assertions.assertArrayEquals(new byte[] {7}, DatabendUtil.readBinary(resultSet, 4));
    }

    @Test
    public void aRowWithABinaryColumnCarriesTheBytes() throws Exception {
        ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getInt(1)).thenReturn(1);
        when(resultSet.getObject(2)).thenReturn("43414645");
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "payload"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.INT_TYPE, PrimitiveByteArrayType.INSTANCE
                        });

        SeaTunnelRow row = DatabendUtil.convertToSeaTunnelRow(resultSet, rowType);

        Assertions.assertEquals(1, row.getField(0));
        Assertions.assertArrayEquals(
                "CAFE".getBytes(StandardCharsets.US_ASCII), (byte[]) row.getField(1));
    }

    @Test
    public void undecodableBinaryTextFailsTheRowInsteadOfBecomingNull() throws Exception {
        // convertToSeaTunnelRow turns an SQLException of one field into a NULL value, so a decode
        // failure must not be an SQLException.
        ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getObject(1)).thenReturn("not hex");
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"payload"},
                        new SeaTunnelDataType<?>[] {PrimitiveByteArrayType.INSTANCE});

        DatabendConnectorException e =
                Assertions.assertThrows(
                        DatabendConnectorException.class,
                        () -> DatabendUtil.convertToSeaTunnelRow(resultSet, rowType));
        Assertions.assertTrue(e.getMessage().contains("binary value of column 1"), e.getMessage());
    }

    private static final SeaTunnelRowType BYTES_ROW =
            new SeaTunnelRowType(
                    new String[] {"id", "payload"},
                    new SeaTunnelDataType<?>[] {
                        BasicType.INT_TYPE, PrimitiveByteArrayType.INSTANCE
                    });

    /** A connection whose setting query returns the given value, or no row when it is null. */
    private static Connection serverWithBinaryOutputFormat(String format) throws Exception {
        ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.next()).thenReturn(format != null);
        when(resultSet.getString(1)).thenReturn(format);
        Statement statement = mock(Statement.class);
        when(statement.executeQuery(DatabendUtil.BINARY_OUTPUT_FORMAT_SQL)).thenReturn(resultSet);
        Connection connection = mock(Connection.class);
        when(connection.createStatement()).thenReturn(statement);
        return connection;
    }

    @Test
    public void hexBinaryOutputIsAccepted() throws Exception {
        DatabendUtil.checkBinaryOutputFormat(serverWithBinaryOutputFormat("hex"), BYTES_ROW);
        DatabendUtil.checkBinaryOutputFormat(serverWithBinaryOutputFormat("HEX"), BYTES_ROW);
    }

    @Test
    public void otherBinaryOutputFormatsFailBeforeAnyRowIsRead() throws Exception {
        // Under base64 three zero bytes arrive as "AAAA", which would decode as hex to AA AA.
        for (String format :
                new String[] {"base64", "utf-8", "utf8", "utf-8-lossy", "utf8-lossy"}) {
            DatabendConnectorException e =
                    Assertions.assertThrows(
                            DatabendConnectorException.class,
                            () ->
                                    DatabendUtil.checkBinaryOutputFormat(
                                            serverWithBinaryOutputFormat(format), BYTES_ROW));
            Assertions.assertTrue(
                    e.getMessage().contains("binary_output_format is '" + format + "'"),
                    e.getMessage());
            Assertions.assertTrue(
                    e.getMessage().contains("session_settings=binary_output_format=hex"),
                    e.getMessage());
        }
    }

    @Test
    public void aServerWithoutTheSettingIsNotChecked() throws Exception {
        // Releases before the setting (such as v1.2.71) return no row.
        DatabendUtil.checkBinaryOutputFormat(serverWithBinaryOutputFormat(null), BYTES_ROW);
    }

    @Test
    public void aRowWithoutBytesDoesNotQueryTheSetting() throws Exception {
        Connection connection = serverWithBinaryOutputFormat("base64");
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new SeaTunnelDataType<?>[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});

        DatabendUtil.checkBinaryOutputFormat(connection, rowType);

        verify(connection, never()).createStatement();
    }

    /** A databend-jdbc connection whose binary_format url property is the given value. */
    private static Connection sinkConnectionWithBinaryFormat(String format) throws Exception {
        DatabendConnection connection = mock(DatabendConnection.class);
        when(connection.isWrapperFor(DatabendConnection.class)).thenReturn(true);
        when(connection.unwrap(DatabendConnection.class)).thenReturn(connection);
        when(connection.binaryFormat()).thenReturn(format);
        return connection;
    }

    @Test
    public void theSinkAcceptsTheDefaultOrHexBinaryFormat() throws Exception {
        // The driver's default is the empty string: no binary_format is sent with the load.
        DatabendUtil.checkSinkBinaryFormat(sinkConnectionWithBinaryFormat(""), BYTES_ROW);
        DatabendUtil.checkSinkBinaryFormat(sinkConnectionWithBinaryFormat(null), BYTES_ROW);
        DatabendUtil.checkSinkBinaryFormat(sinkConnectionWithBinaryFormat("hex"), BYTES_ROW);
        DatabendUtil.checkSinkBinaryFormat(sinkConnectionWithBinaryFormat("HEX"), BYTES_ROW);
    }

    @Test
    public void theSinkRejectsABinaryFormatThatWouldStoreOtherBytes() throws Exception {
        // Under binary_format=base64 the hex text CAFE is stored as the bytes 08 01 44.
        DatabendConnectorException e =
                Assertions.assertThrows(
                        DatabendConnectorException.class,
                        () ->
                                DatabendUtil.checkSinkBinaryFormat(
                                        sinkConnectionWithBinaryFormat("base64"), BYTES_ROW));
        Assertions.assertTrue(
                e.getMessage().contains("the url sets binary_format=base64"), e.getMessage());
    }

    @Test
    public void theSinkCheckSkipsRowsWithoutBytesAndOtherConnections() throws Exception {
        Connection base64 = sinkConnectionWithBinaryFormat("base64");
        SeaTunnelRowType noBytes =
                new SeaTunnelRowType(
                        new String[] {"id"}, new SeaTunnelDataType<?>[] {BasicType.INT_TYPE});
        DatabendUtil.checkSinkBinaryFormat(base64, noBytes);
        verify((DatabendConnection) base64, never()).binaryFormat();

        // A connection that is not databend-jdbc, such as a test double, is not checked.
        DatabendUtil.checkSinkBinaryFormat(mock(Connection.class), BYTES_ROW);
    }
}
