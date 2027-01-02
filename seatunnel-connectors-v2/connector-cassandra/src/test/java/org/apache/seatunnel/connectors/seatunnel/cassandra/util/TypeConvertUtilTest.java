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

package org.apache.seatunnel.connectors.seatunnel.cassandra.util;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.cassandra.exception.CassandraConnectorException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinition;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinitions;
import com.datastax.oss.driver.internal.core.cql.DefaultRow;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.response.result.ColumnSpec;
import com.datastax.oss.protocol.internal.response.result.RawType;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class TypeConvertUtilTest {

    private static final UUID ID = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
    private static final RawType UUID_TYPE =
            RawType.PRIMITIVES.get(ProtocolConstants.DataType.UUID);
    private static final RawType DECIMAL =
            RawType.PRIMITIVES.get(ProtocolConstants.DataType.DECIMAL);
    private static final RawType TEXT = RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR);

    @Test
    void readsUuidListAsStrings() {
        Assertions.assertArrayEquals(
                new String[] {ID.toString()},
                (String[])
                        readCollection(
                                new RawType.RawList(UUID_TYPE),
                                TypeCodecs.listOf(TypeCodecs.UUID),
                                List.of(ID)));
    }

    @Test
    void readsUuidSetAsStrings() {
        Assertions.assertArrayEquals(
                new String[] {ID.toString()},
                (String[])
                        readCollection(
                                new RawType.RawSet(UUID_TYPE),
                                TypeCodecs.setOf(TypeCodecs.UUID),
                                Set.of(ID)));
    }

    @Test
    void readsDecimalListAsDoublesInOrder() {
        Assertions.assertArrayEquals(
                new Double[] {10.5, -1.25},
                (Double[])
                        readCollection(
                                new RawType.RawList(DECIMAL),
                                TypeCodecs.listOf(TypeCodecs.DECIMAL),
                                List.of(new BigDecimal("10.50"), new BigDecimal("-1.25"))));
    }

    @Test
    void readsVarintElementsAndValuesWithoutLosingPrecision() {
        BigInteger value = new BigInteger("123456789012345678901234567890");
        RawType varint = RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARINT);
        Assertions.assertArrayEquals(
                new String[] {value.toString()},
                (String[])
                        readCollection(
                                new RawType.RawList(varint),
                                TypeCodecs.listOf(TypeCodecs.VARINT),
                                List.of(value)));
        Assertions.assertEquals(
                Map.of("n", value.toString()),
                readCollection(
                        new RawType.RawMap(TEXT, varint),
                        TypeCodecs.mapOf(TypeCodecs.TEXT, TypeCodecs.VARINT),
                        Map.of("n", value)));
    }

    @Test
    void readsInetElementsAndKeysAsHostAddresses() throws UnknownHostException {
        InetAddress address = InetAddress.getByName("192.0.2.1");
        RawType inet = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INET);
        Assertions.assertArrayEquals(
                new String[] {"192.0.2.1"},
                (String[])
                        readCollection(
                                new RawType.RawSet(inet),
                                TypeCodecs.setOf(TypeCodecs.INET),
                                Set.of(address)));
        Assertions.assertEquals(
                Map.of("192.0.2.1", 1),
                readCollection(
                        new RawType.RawMap(
                                inet, RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT)),
                        TypeCodecs.mapOf(TypeCodecs.INET, TypeCodecs.INT),
                        Map.of(address, 1)));
    }

    @Test
    void readsTimestampMapValuesAsLocalDateTimes() {
        Instant instant = Instant.parse("2025-01-01T12:34:56.789Z");
        RawType timestamp = RawType.PRIMITIVES.get(ProtocolConstants.DataType.TIMESTAMP);
        Assertions.assertEquals(
                Map.of("time", LocalDateTime.ofInstant(instant, ZoneId.systemDefault())),
                readCollection(
                        new RawType.RawMap(TEXT, timestamp),
                        TypeCodecs.mapOf(TypeCodecs.TEXT, TypeCodecs.TIMESTAMP),
                        Map.of("time", instant)));
    }

    @Test
    void readsOnlyTheBytesOfEachBlobMapValue() {
        RawType blob = RawType.PRIMITIVES.get(ProtocolConstants.DataType.BLOB);
        Map<?, ?> values =
                (Map<?, ?>)
                        readCollection(
                                new RawType.RawMap(TEXT, blob),
                                TypeCodecs.mapOf(TypeCodecs.TEXT, TypeCodecs.BLOB),
                                Map.of(
                                        "data",
                                        ByteBuffer.wrap(new byte[] {1, -1}),
                                        "empty",
                                        ByteBuffer.allocate(0)));
        Assertions.assertArrayEquals(new Byte[] {1, -1}, (Byte[]) values.get("data"));
        Assertions.assertArrayEquals(new Byte[0], (Byte[]) values.get("empty"));
    }

    @Test
    void convertsMapKeysAndValues() {
        Assertions.assertEquals(
                Map.of("uid", ID.toString()),
                readCollection(
                        new RawType.RawMap(TEXT, UUID_TYPE),
                        TypeCodecs.mapOf(TypeCodecs.TEXT, TypeCodecs.UUID),
                        Map.of("uid", ID)));
        Assertions.assertEquals(
                Map.of(ID.toString(), 10.5),
                readCollection(
                        new RawType.RawMap(UUID_TYPE, DECIMAL),
                        TypeCodecs.mapOf(TypeCodecs.UUID, TypeCodecs.DECIMAL),
                        Map.of(ID, new BigDecimal("10.50"))));
    }

    @Test
    void rejectsDecimalMapKeysThatRoundToTheSameDouble() {
        Map<BigDecimal, String> values =
                Map.of(
                        new BigDecimal("9007199254740992"),
                        "a",
                        new BigDecimal("9007199254740993"),
                        "b");
        Assertions.assertThrows(
                CassandraConnectorException.class,
                () ->
                        readCollection(
                                new RawType.RawMap(DECIMAL, TEXT),
                                TypeCodecs.mapOf(TypeCodecs.DECIMAL, TypeCodecs.TEXT),
                                values));
    }

    @Test
    void keepsArrayTypeForEmptyAndTextLists() {
        Assertions.assertArrayEquals(
                new Double[0],
                (Double[])
                        readCollection(
                                new RawType.RawList(DECIMAL),
                                TypeCodecs.listOf(TypeCodecs.DECIMAL),
                                List.of()));
        Assertions.assertArrayEquals(
                new String[] {"abc"},
                (String[])
                        readCollection(
                                new RawType.RawList(TEXT),
                                TypeCodecs.listOf(TypeCodecs.TEXT),
                                List.of("abc")));
    }

    private static <T> Object readCollection(RawType type, TypeCodec<T> codec, T value) {
        Row row = driverRow(type, codec.encode(value, ProtocolVersion.DEFAULT));
        return TypeConvertUtil.buildSeaTunnelRow(row).getField(0);
    }

    @Test
    void testBuildSeaTunnelRowKeepsNullTimestamp() {
        Row row = mock(Row.class);
        ColumnDefinitions columnDefinitions = mock(ColumnDefinitions.class);
        ColumnDefinition columnDefinition = mock(ColumnDefinition.class);

        when(row.size()).thenReturn(1);
        when(row.getColumnDefinitions()).thenReturn(columnDefinitions);
        when(columnDefinitions.get(0)).thenReturn(columnDefinition);
        when(columnDefinition.getType()).thenReturn(DataTypes.TIMESTAMP);
        when(row.getInstant(0)).thenReturn(null);

        SeaTunnelRow seaTunnelRow = TypeConvertUtil.buildSeaTunnelRow(row);

        Assertions.assertNull(seaTunnelRow.getField(0));
    }

    @Test
    void nullCellsBecomeNullFieldsForEveryType() {
        RawType text = RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR);
        RawType integer = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
        List<RawType> types =
                new ArrayList<>(
                        Arrays.asList(
                                new RawType.RawList(text),
                                new RawType.RawList(integer),
                                new RawType.RawSet(text),
                                new RawType.RawMap(text, integer)));
        for (int code :
                new int[] {
                    ProtocolConstants.DataType.ASCII,
                    ProtocolConstants.DataType.VARCHAR,
                    ProtocolConstants.DataType.VARINT,
                    ProtocolConstants.DataType.TIMEUUID,
                    ProtocolConstants.DataType.UUID,
                    ProtocolConstants.DataType.INET,
                    ProtocolConstants.DataType.TINYINT,
                    ProtocolConstants.DataType.SMALLINT,
                    ProtocolConstants.DataType.INT,
                    ProtocolConstants.DataType.BIGINT,
                    ProtocolConstants.DataType.FLOAT,
                    ProtocolConstants.DataType.DOUBLE,
                    ProtocolConstants.DataType.DECIMAL,
                    ProtocolConstants.DataType.BOOLEAN,
                    ProtocolConstants.DataType.TIME,
                    ProtocolConstants.DataType.DATE,
                    ProtocolConstants.DataType.TIMESTAMP,
                    ProtocolConstants.DataType.BLOB
                }) {
            types.add(RawType.PRIMITIVES.get(code));
        }

        for (RawType type : types) {
            SeaTunnelRow seaTunnelRow = TypeConvertUtil.buildSeaTunnelRow(driverRow(type, null));

            Assertions.assertNull(seaTunnelRow.getField(0), "protocol type " + type.id);
        }
    }

    @Test
    void storedZeroAndFalseAreStillRead() {
        RawType integer = RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT);
        RawType bool = RawType.PRIMITIVES.get(ProtocolConstants.DataType.BOOLEAN);

        Assertions.assertEquals(
                0,
                TypeConvertUtil.buildSeaTunnelRow(
                                driverRow(
                                        integer, TypeCodecs.INT.encode(0, ProtocolVersion.DEFAULT)))
                        .getField(0));
        Assertions.assertEquals(
                false,
                TypeConvertUtil.buildSeaTunnelRow(
                                driverRow(
                                        bool,
                                        TypeCodecs.BOOLEAN.encode(false, ProtocolVersion.DEFAULT)))
                        .getField(0));
    }

    @Test
    void nullValuesAreBoundAsNullForEveryType() {
        List<DataType> types =
                Arrays.asList(
                        DataTypes.ASCII,
                        DataTypes.TEXT,
                        DataTypes.VARINT,
                        DataTypes.TIMEUUID,
                        DataTypes.UUID,
                        DataTypes.INET,
                        DataTypes.TINYINT,
                        DataTypes.SMALLINT,
                        DataTypes.INT,
                        DataTypes.BIGINT,
                        DataTypes.COUNTER,
                        DataTypes.FLOAT,
                        DataTypes.DOUBLE,
                        DataTypes.DECIMAL,
                        DataTypes.BOOLEAN,
                        DataTypes.TIME,
                        DataTypes.DATE,
                        DataTypes.TIMESTAMP,
                        DataTypes.BLOB,
                        DataTypes.listOf(DataTypes.TEXT),
                        DataTypes.setOf(DataTypes.TEXT),
                        DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT));

        for (DataType type : types) {
            BoundStatement statement = mock(BoundStatement.class, RETURNS_SELF);

            Assertions.assertSame(
                    statement,
                    TypeConvertUtil.reconvertAndInject(statement, 3, type, null),
                    type.toString());

            verify(statement).setToNull(3);
            verifyNoMoreInteractions(statement);
        }
    }

    @Test
    void nonNullValuesAreStillBound() {
        BoundStatement statement = mock(BoundStatement.class, RETURNS_SELF);

        TypeConvertUtil.reconvertAndInject(statement, 0, DataTypes.INT, 0);

        verify(statement).setInt(0, 0);
        verifyNoMoreInteractions(statement);
    }

    /** Builds a real driver row so the driver selects the codec from the CQL type. */
    private static Row driverRow(RawType type, ByteBuffer value) {
        ColumnDefinition definition =
                new DefaultColumnDefinition(
                        new ColumnSpec("test", "t", "c", 0, type), AttachmentPoint.NONE);
        return new DefaultRow(
                DefaultColumnDefinitions.valueOf(Collections.singletonList(definition)),
                Collections.singletonList(value),
                AttachmentPoint.NONE);
    }
}
