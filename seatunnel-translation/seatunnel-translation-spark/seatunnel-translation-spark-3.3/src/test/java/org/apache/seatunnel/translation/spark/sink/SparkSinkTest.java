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

package org.apache.seatunnel.translation.spark.sink;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.sink.DefaultSinkWriterContext;
import org.apache.seatunnel.api.sink.DirtyDataAwareSinkWriter;
import org.apache.seatunnel.api.sink.DirtyDataValidator;
import org.apache.seatunnel.api.sink.DirtyRecordCollector;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.ValidatingDirtyRecordCollector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.doris.sink.DorisSink;
import org.apache.seatunnel.connectors.doris.sink.writer.DorisStreamLoad;
import org.apache.seatunnel.connectors.doris.sink.writer.LabelGenerator;
import org.apache.seatunnel.translation.spark.execution.MultiTableManager;
import org.apache.seatunnel.translation.spark.sink.write.SeaTunnelSparkDataWriter;
import org.apache.seatunnel.translation.spark.sink.write.SeaTunnelSparkDataWriterFactory;
import org.apache.seatunnel.translation.spark.sink.write.SeaTunnelSparkWriterCommitMessage;
import org.apache.seatunnel.translation.spark.utils.TypeConverterUtils;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.expressions.GenericRow;
import org.apache.spark.sql.connector.write.WriterCommitMessage;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.MapType;
import org.apache.spark.sql.types.StructType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;

import java.io.Closeable;
import java.io.IOException;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.spark.sql.types.DataTypes.BooleanType;
import static org.apache.spark.sql.types.DataTypes.ByteType;
import static org.apache.spark.sql.types.DataTypes.DateType;
import static org.apache.spark.sql.types.DataTypes.DoubleType;
import static org.apache.spark.sql.types.DataTypes.FloatType;
import static org.apache.spark.sql.types.DataTypes.IntegerType;
import static org.apache.spark.sql.types.DataTypes.LongType;
import static org.apache.spark.sql.types.DataTypes.NullType;
import static org.apache.spark.sql.types.DataTypes.ShortType;
import static org.apache.spark.sql.types.DataTypes.StringType;
import static org.apache.spark.sql.types.DataTypes.TimestampType;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class SparkSinkTest {

    @Test
    public void shouldUseDistinctDorisLabelsAcrossStreamingEpochs() throws Exception {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"value"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
        CatalogTable table =
                CatalogTableUtil.getCatalogTable("doris", "test", null, "epochs", rowType);
        DorisSink sink =
                spy(
                        new DorisSink(
                                ReadonlyConfig.fromMap(
                                        Map.of(
                                                "fenodes",
                                                "localhost:8030",
                                                "username",
                                                "root",
                                                "password",
                                                "",
                                                "database",
                                                "test",
                                                "table",
                                                "epochs",
                                                "sink.enable-2pc",
                                                true,
                                                "doris.config",
                                                Map.of("format", "json"))),
                                table));
        sink.setJobContext(new JobContext(13060L));
        List<SinkWriter<?, ?, ?>> writers = new ArrayList<>();
        doAnswer(
                        invocation -> {
                            SinkWriter<?, ?, ?> writer =
                                    (SinkWriter<?, ?, ?>) invocation.callRealMethod();
                            writers.add(writer);
                            return writer;
                        })
                .when(sink)
                .createWriter(any());
        List<String> labels = new ArrayList<>();
        List<Closeable> clients = new ArrayList<>();
        // Mock only the HTTP boundary; construct the production Doris writer and label generator.
        try (MockedConstruction<DorisStreamLoad> loads =
                mockConstruction(
                        DorisStreamLoad.class,
                        (load, context) -> {
                            labels.add(
                                    ((LabelGenerator) context.arguments().get(3))
                                            .generateLabel(1L));
                            clients.add((Closeable) context.arguments().get(4));
                        })) {
            SeaTunnelSparkDataWriterFactory<?, ?> factory =
                    new SeaTunnelSparkDataWriterFactory<>(
                            sink, new CatalogTable[] {table}, "13060", 1);
            factory.createWriter(0, 99L, 0L);
            factory.createWriter(0, 100L, 1L);
            assertEquals(2, labels.size());
            assertNotEquals(
                    labels.get(0),
                    labels.get(1),
                    "A completed Doris label must not be reused in the next epoch");
        } finally {
            for (SinkWriter<?, ?, ?> writer : writers) {
                writer.close();
            }
            for (Closeable client : clients) {
                client.close();
            }
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    public void shouldSeparateTaskIdentityFromStablePartitionAcrossRetriesAndEpochs()
            throws Exception {
        SeaTunnelSink<SeaTunnelRow, Object, Object, Object> sink = mock(SeaTunnelSink.class);
        SinkWriter<SeaTunnelRow, Object, Object> writer = mock(SinkWriter.class);
        when(sink.createWriter(any())).thenReturn(writer);
        when(sink.createCommitter()).thenReturn(Optional.empty());
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"value"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
        CatalogTable catalogTable =
                CatalogTableUtil.getCatalogTable("test", "test", "test", "test", rowType);
        DirtyRecordCollector dirtyRecordCollector = new TestDirtyRecordCollector();
        SeaTunnelSparkDataWriterFactory<Object, Object> factory =
                new SeaTunnelSparkDataWriterFactory<>(
                        sink, new CatalogTable[] {catalogTable}, "job-id", 4, dirtyRecordCollector);

        factory.createWriter(2, 99L);
        factory.createWriter(2, 100L, 0L);
        factory.createWriter(2, 101L, 0L);
        factory.createWriter(2, 102L, 1L);
        factory.createWriter(3, 103L, 1L);

        ArgumentCaptor<SinkWriter.Context> contextCaptor =
                ArgumentCaptor.forClass(SinkWriter.Context.class);
        verify(sink, times(5)).createWriter(contextCaptor.capture());
        DefaultSerializer<SinkWriter.Context> serializer = new DefaultSerializer<>();
        for (int i = 0; i < 5; i++) {
            SinkWriter.Context context = contextCaptor.getAllValues().get(i);
            assertSame(dirtyRecordCollector, context.getDirtyRecordCollector());
            context = serializer.deserialize(serializer.serialize(context));
            assertEquals(99 + i, context.getIndexOfSubtask());
            assertEquals(i == 4 ? 3 : 2, context.getStableSubtaskIndex());
            assertEquals(4, context.getNumberOfParallelSubtasks());
        }
    }

    @Test
    public void testSparkSinkWriteDataWithCopy() {
        // We should make sure that the data is written to the sink with copy.
        SparkSession spark =
                SparkSession.builder()
                        .master("local")
                        .appName("testSparkSinkWriteDataWithCopy")
                        .getOrCreate();
        StructType structType =
                new StructType()
                        .add("int", IntegerType)
                        .add("string", StringType)
                        .add("boolean", BooleanType)
                        .add("float", FloatType)
                        .add("double", DoubleType)
                        .add("byte", ByteType)
                        .add("short", ShortType)
                        .add("long", LongType)
                        .add("decimal", new DecimalType(10, 2))
                        .add("date", DateType)
                        // .add("time", TimeType) unsupported time type in Spark 3.3.0. Please trace
                        // https://issues.apache.org/jira/browse/SPARK-41549
                        .add("timestamp", TimestampType)
                        .add("null", NullType)
                        .add("array_string", new ArrayType(StringType, true))
                        .add("array_boolean", new ArrayType(BooleanType, true))
                        .add("array_byte", new ArrayType(ByteType, true))
                        .add("array_short", new ArrayType(ShortType, true))
                        .add("array_int", new ArrayType(IntegerType, true))
                        .add("array_long", new ArrayType(LongType, true))
                        .add("array_float", new ArrayType(FloatType, true))
                        .add("array_double", new ArrayType(DoubleType, true))
                        .add("map", new MapType(StringType, StringType, true));

        GenericRow row1 =
                new GenericRow(
                        new Object[] {
                            42,
                            "string1",
                            true,
                            1.1f,
                            33.33,
                            (byte) 1,
                            (short) 2,
                            Long.MAX_VALUE,
                            new BigDecimal("55.55"),
                            LocalDate.parse("2021-01-01"),
                            Timestamp.valueOf("2021-01-01 00:00:00"),
                            null,
                            Arrays.asList("string1", "string2", "string3"),
                            Arrays.asList(true, false, true),
                            Arrays.asList((byte) 1, (byte) 2, (byte) 3),
                            Arrays.asList((short) 1, (short) 2, (short) 3),
                            Arrays.asList(1, 2, 3),
                            Arrays.asList(1L, 2L, 3L),
                            Arrays.asList(1.1f, 2.2f, 3.3f),
                            Arrays.asList(11.11, 22.22, 33.33),
                            new HashMap<String, String>() {
                                {
                                    put("key1", "value1");
                                    put("key2", "value2");
                                    put("key3", "value3");
                                }
                            }
                        });

        GenericRow row1WithRow =
                new GenericRow(
                        new Object[] {
                            (byte) 1,
                            "test.test.test",
                            42,
                            "string1",
                            true,
                            1.1f,
                            33.33,
                            (byte) 1,
                            (short) 2,
                            Long.MAX_VALUE,
                            new BigDecimal("55.55"),
                            LocalDate.parse("2021-01-01"),
                            Timestamp.valueOf("2021-01-01 00:00:00"),
                            null,
                            Arrays.asList("string1", "string2", "string3"),
                            Arrays.asList(true, false, true),
                            Arrays.asList((byte) 1, (byte) 2, (byte) 3),
                            Arrays.asList((short) 1, (short) 2, (short) 3),
                            Arrays.asList(1, 2, 3),
                            Arrays.asList(1L, 2L, 3L),
                            Arrays.asList(1.1f, 2.2f, 3.3f),
                            Arrays.asList(11.11, 22.22, 33.33),
                            new HashMap<String, String>() {
                                {
                                    put("key1", "value1");
                                    put("key2", "value2");
                                    put("key3", "value3");
                                }
                            },
                            row1
                        });

        GenericRow row2 =
                new GenericRow(
                        new Object[] {
                            12,
                            "string2",
                            false,
                            2.2f,
                            43.33,
                            (byte) 5,
                            (short) 42,
                            Long.MAX_VALUE - 1,
                            new BigDecimal("25.55"),
                            LocalDate.parse("2011-01-01"),
                            Timestamp.valueOf("2020-01-01 00:00:00"),
                            null,
                            Arrays.asList("string3", "string2", "string1"),
                            Arrays.asList(true, false, false),
                            Arrays.asList((byte) 3, (byte) 4, (byte) 5),
                            Arrays.asList((short) 2, (short) 6, (short) 8),
                            Arrays.asList(2, 4, 6),
                            Arrays.asList(643634L, 421412L, 543543L),
                            Arrays.asList(1.24f, 21.2f, 32.3f),
                            Arrays.asList(421.11, 5322.22, 323.33),
                            new HashMap<String, String>() {
                                {
                                    put("key2", "value534");
                                    put("key3", "value3");
                                    put("key4", "value43");
                                }
                            }
                        });

        GenericRow row2WithRow =
                new GenericRow(
                        new Object[] {
                            (byte) 1,
                            "test.test.test",
                            12,
                            "string2",
                            false,
                            2.2f,
                            43.33,
                            (byte) 5,
                            (short) 42,
                            Long.MAX_VALUE - 1,
                            new BigDecimal("25.55"),
                            LocalDate.parse("2011-01-01"),
                            Timestamp.valueOf("2020-01-01 00:00:00"),
                            null,
                            Arrays.asList("string3", "string2", "string1"),
                            Arrays.asList(true, false, false),
                            Arrays.asList((byte) 3, (byte) 4, (byte) 5),
                            Arrays.asList((short) 2, (short) 6, (short) 8),
                            Arrays.asList(2, 4, 6),
                            Arrays.asList(643634L, 421412L, 543543L),
                            Arrays.asList(1.24f, 21.2f, 32.3f),
                            Arrays.asList(421.11, 5322.22, 323.33),
                            new HashMap<String, String>() {
                                {
                                    put("key2", "value534");
                                    put("key3", "value3");
                                    put("key4", "value43");
                                }
                            },
                            row2
                        });

        GenericRow row3 =
                new GenericRow(
                        new Object[] {
                            233,
                            "string3",
                            true,
                            231.1f,
                            3533.33,
                            (byte) 7,
                            (short) 2,
                            Long.MAX_VALUE - 2,
                            new BigDecimal("65.55"),
                            LocalDate.parse("2001-01-01"),
                            Timestamp.valueOf("2031-01-01 00:00:00"),
                            null,
                            Arrays.asList("string1fsa", "stringdsa2", "strfdsaing3"),
                            Arrays.asList(false, true, true),
                            Arrays.asList((byte) 6, (byte) 2, (byte) 1),
                            Arrays.asList((short) 7, (short) 8, (short) 9),
                            Arrays.asList(3, 77, 22),
                            Arrays.asList(143L, 642L, 533L),
                            Arrays.asList(24.1f, 54.2f, 1.3f),
                            Arrays.asList(431.11, 2422.22, 3243.33),
                            new HashMap<String, String>() {
                                {
                                    put("keyfs1", "valfdsue1");
                                    put("kedfasy2", "vafdslue2");
                                    put("kefdsay3", "vfdasalue3");
                                }
                            }
                        });

        GenericRow row3WithRow =
                new GenericRow(
                        new Object[] {
                            (byte) 1,
                            "test.test.test",
                            233,
                            "string3",
                            true,
                            231.1f,
                            3533.33,
                            (byte) 7,
                            (short) 2,
                            Long.MAX_VALUE - 2,
                            new BigDecimal("65.55"),
                            LocalDate.parse("2001-01-01"),
                            Timestamp.valueOf("2031-01-01 00:00:00"),
                            null,
                            Arrays.asList("string1fsa", "stringdsa2", "strfdsaing3"),
                            Arrays.asList(false, true, true),
                            Arrays.asList((byte) 6, (byte) 2, (byte) 1),
                            Arrays.asList((short) 7, (short) 8, (short) 9),
                            Arrays.asList(3, 77, 22),
                            Arrays.asList(143L, 642L, 533L),
                            Arrays.asList(24.1f, 54.2f, 1.3f),
                            Arrays.asList(431.11, 2422.22, 3243.33),
                            new HashMap<String, String>() {
                                {
                                    put("keyfs1", "valfdsue1");
                                    put("kedfasy2", "vafdslue2");
                                    put("kefdsay3", "vfdasalue3");
                                }
                            },
                            row3
                        });

        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {
                            "int",
                            "string",
                            "boolean",
                            "float",
                            "double",
                            "byte",
                            "short",
                            "long",
                            "decimal",
                            "date",
                            "timestamp",
                            "null",
                            "array_string",
                            "array_boolean",
                            "array_byte",
                            "array_short",
                            "array_int",
                            "array_long",
                            "array_float",
                            "array_double",
                            "map",
                            "row"
                        },
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.BOOLEAN_TYPE,
                            BasicType.FLOAT_TYPE,
                            BasicType.DOUBLE_TYPE,
                            BasicType.BYTE_TYPE,
                            BasicType.SHORT_TYPE,
                            BasicType.LONG_TYPE,
                            new org.apache.seatunnel.api.table.type.DecimalType(10, 2),
                            LocalTimeType.LOCAL_DATE_TYPE,
                            LocalTimeType.LOCAL_DATE_TIME_TYPE,
                            BasicType.VOID_TYPE,
                            org.apache.seatunnel.api.table.type.ArrayType.STRING_ARRAY_TYPE,
                            org.apache.seatunnel.api.table.type.ArrayType.BOOLEAN_ARRAY_TYPE,
                            org.apache.seatunnel.api.table.type.ArrayType.BYTE_ARRAY_TYPE,
                            org.apache.seatunnel.api.table.type.ArrayType.SHORT_ARRAY_TYPE,
                            org.apache.seatunnel.api.table.type.ArrayType.INT_ARRAY_TYPE,
                            org.apache.seatunnel.api.table.type.ArrayType.LONG_ARRAY_TYPE,
                            org.apache.seatunnel.api.table.type.ArrayType.FLOAT_ARRAY_TYPE,
                            org.apache.seatunnel.api.table.type.ArrayType.DOUBLE_ARRAY_TYPE,
                            new org.apache.seatunnel.api.table.type.MapType<>(
                                    BasicType.STRING_TYPE, BasicType.STRING_TYPE),
                            new SeaTunnelRowType(
                                    new String[] {
                                        "int",
                                        "string",
                                        "boolean",
                                        "float",
                                        "double",
                                        "byte",
                                        "short",
                                        "long",
                                        "decimal",
                                        "date",
                                        "timestamp",
                                        "null",
                                        "array_string",
                                        "array_boolean",
                                        "array_byte",
                                        "array_short",
                                        "array_int",
                                        "array_long",
                                        "array_float",
                                        "array_double",
                                        "map"
                                    },
                                    new SeaTunnelDataType[] {
                                        BasicType.INT_TYPE,
                                        BasicType.STRING_TYPE,
                                        BasicType.BOOLEAN_TYPE,
                                        BasicType.FLOAT_TYPE,
                                        BasicType.DOUBLE_TYPE,
                                        BasicType.BYTE_TYPE,
                                        BasicType.SHORT_TYPE,
                                        BasicType.LONG_TYPE,
                                        new org.apache.seatunnel.api.table.type.DecimalType(10, 2),
                                        LocalTimeType.LOCAL_DATE_TYPE,
                                        LocalTimeType.LOCAL_DATE_TIME_TYPE,
                                        BasicType.VOID_TYPE,
                                        org.apache.seatunnel.api.table.type.ArrayType
                                                .STRING_ARRAY_TYPE,
                                        org.apache.seatunnel.api.table.type.ArrayType
                                                .BOOLEAN_ARRAY_TYPE,
                                        org.apache.seatunnel.api.table.type.ArrayType
                                                .BYTE_ARRAY_TYPE,
                                        org.apache.seatunnel.api.table.type.ArrayType
                                                .SHORT_ARRAY_TYPE,
                                        org.apache.seatunnel.api.table.type.ArrayType
                                                .INT_ARRAY_TYPE,
                                        org.apache.seatunnel.api.table.type.ArrayType
                                                .LONG_ARRAY_TYPE,
                                        org.apache.seatunnel.api.table.type.ArrayType
                                                .FLOAT_ARRAY_TYPE,
                                        org.apache.seatunnel.api.table.type.ArrayType
                                                .DOUBLE_ARRAY_TYPE,
                                        new org.apache.seatunnel.api.table.type.MapType<>(
                                                BasicType.STRING_TYPE, BasicType.STRING_TYPE)
                                    })
                        });
        structType.add("row", structType);
        StructType parcelStructType = (StructType) TypeConverterUtils.parcel(rowType);
        Dataset<Row> dataset =
                spark.createDataFrame(
                        Arrays.asList(row1WithRow, row2WithRow, row3WithRow), parcelStructType);
        SparkSinkInjector.inject(
                        dataset.write(),
                        new SeaTunnelSinkWithBuffer(),
                        new CatalogTable[] {
                            CatalogTableUtil.getCatalogTable(
                                    "test", "test", "test", "test", rowType)
                        },
                        spark.sparkContext().applicationId(),
                        spark.sparkContext().defaultParallelism())
                .option("checkpointLocation", "/tmp")
                .mode(SaveMode.Append)
                .save();
        spark.close();
    }

    @Test
    public void testSparkDataWriterAbortAndCloseReleaseDirtyCollectorOnce() throws Exception {
        AtomicInteger collectorCloseCount = new AtomicInteger();
        AtomicInteger validatorCloseCount = new AtomicInteger();
        DirtyRecordCollector collector =
                new DirtyRecordCollector() {
                    @Override
                    public void collect(
                            int subTaskIndex,
                            Object dirtyRecord,
                            Throwable exception,
                            String errorMessage,
                            CatalogTable catalogTable) {}

                    @Override
                    public void close() {
                        collectorCloseCount.incrementAndGet();
                    }
                };
        DirtyDataValidator validator =
                new DirtyDataValidator() {
                    @Override
                    public ValidationResult validate(
                            SeaTunnelRow record, CatalogTable catalogTable) {
                        return ValidationResult.clean();
                    }

                    @Override
                    public void close() {
                        validatorCloseCount.incrementAndGet();
                    }
                };
        SinkWriter.Context context =
                new DefaultSinkWriterContext(
                        0,
                        1,
                        event -> {},
                        new ValidatingDirtyRecordCollector(collector, validator));
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        "test",
                        "test",
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"id"}, new SeaTunnelDataType[] {BasicType.INT_TYPE}));
        AtomicInteger delegateAbortCount = new AtomicInteger();
        AtomicInteger delegateCloseCount = new AtomicInteger();
        SinkWriter<SeaTunnelRow, Void, Void> delegate =
                new SeaTunnelSinkWithBufferWriter() {
                    @Override
                    public void abortPrepare() {
                        delegateAbortCount.incrementAndGet();
                    }

                    @Override
                    public void close() {
                        delegateCloseCount.incrementAndGet();
                    }
                };
        SinkWriter<SeaTunnelRow, Void, Void> wrapped =
                DirtyDataAwareSinkWriter.wrap(
                        delegate, context.getDirtyRecordCollector(), 0, table, context);
        SeaTunnelSparkDataWriter<Void, Void> dataWriter =
                new SeaTunnelSparkDataWriter<>(
                        wrapped,
                        null,
                        new MultiTableManager(new CatalogTable[] {table}),
                        1L,
                        context);

        dataWriter.abort();
        dataWriter.close();

        Assertions.assertEquals(1, delegateAbortCount.get());
        Assertions.assertEquals(0, delegateCloseCount.get());
        Assertions.assertEquals(1, collectorCloseCount.get());
        Assertions.assertEquals(1, validatorCloseCount.get());
    }

    @Test
    public void testSparkDataWriterFactoryClosesPolicyWhenCreationFails() {
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        "test",
                        "test",
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"id"}, new SeaTunnelDataType[] {BasicType.INT_TYPE}));
        AtomicInteger createFailureCollectorClosed = new AtomicInteger();
        DirtyRecordCollector createFailureCollector =
                new DirtyRecordCollector() {
                    @Override
                    public void collect(
                            int subTaskIndex,
                            Object dirtyRecord,
                            Throwable exception,
                            String errorMessage,
                            CatalogTable catalogTable) {}

                    @Override
                    public void close() {
                        createFailureCollectorClosed.incrementAndGet();
                    }
                };
        SeaTunnelSink<SeaTunnelRow, Void, Void, Void> failingWriterSink =
                new SeaTunnelSink<SeaTunnelRow, Void, Void, Void>() {
                    @Override
                    public String getPluginName() {
                        return "FailingWriterSink";
                    }

                    @Override
                    public SinkWriter<SeaTunnelRow, Void, Void> createWriter(
                            SinkWriter.Context context) throws IOException {
                        throw new IOException("writer-init-failed");
                    }
                };
        SeaTunnelSparkDataWriterFactory<Void, Void> failingWriterFactory =
                new SeaTunnelSparkDataWriterFactory<>(
                        failingWriterSink,
                        new CatalogTable[] {table},
                        "job-1",
                        1,
                        createFailureCollector);
        Assertions.assertThrows(
                RuntimeException.class, () -> failingWriterFactory.createWriter(0, 0L));
        Assertions.assertEquals(1, createFailureCollectorClosed.get());

        AtomicInteger committerFailureCollectorClosed = new AtomicInteger();
        AtomicInteger committerFailureWriterClosed = new AtomicInteger();
        DirtyRecordCollector committerFailureCollector =
                new DirtyRecordCollector() {
                    @Override
                    public void collect(
                            int subTaskIndex,
                            Object dirtyRecord,
                            Throwable exception,
                            String errorMessage,
                            CatalogTable catalogTable) {}

                    @Override
                    public void close() {
                        committerFailureCollectorClosed.incrementAndGet();
                    }
                };
        SeaTunnelSink<SeaTunnelRow, Void, Void, Void> failingCommitterSink =
                new SeaTunnelSink<SeaTunnelRow, Void, Void, Void>() {
                    @Override
                    public String getPluginName() {
                        return "FailingCommitterSink";
                    }

                    @Override
                    public SinkWriter<SeaTunnelRow, Void, Void> createWriter(
                            SinkWriter.Context context) {
                        return new SeaTunnelSinkWithBufferWriter() {
                            @Override
                            public void close() {
                                committerFailureWriterClosed.incrementAndGet();
                            }
                        };
                    }

                    @Override
                    public Optional<SinkCommitter<Void>> createCommitter() throws IOException {
                        throw new IOException("committer-init-failed");
                    }
                };
        SeaTunnelSparkDataWriterFactory<Void, Void> failingCommitterFactory =
                new SeaTunnelSparkDataWriterFactory<>(
                        failingCommitterSink,
                        new CatalogTable[] {table},
                        "job-2",
                        1,
                        committerFailureCollector);
        Assertions.assertThrows(
                RuntimeException.class, () -> failingCommitterFactory.createWriter(0, 0L));
        Assertions.assertEquals(1, committerFailureWriterClosed.get());
        Assertions.assertEquals(1, committerFailureCollectorClosed.get());
    }

    @Test
    public void testSparkDataWriterAbortPreservesPrimaryFailureAndClearsPendingCommit() {
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        "test",
                        "test",
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"id"}, new SeaTunnelDataType[] {BasicType.INT_TYPE}));
        SinkWriter.Context context = new DefaultSinkWriterContext(0, 1, event -> {});
        List<List<String>> abortedCommitInfos = new ArrayList<>();
        SinkWriter<SeaTunnelRow, String, Void> writer =
                new SinkWriter<SeaTunnelRow, String, Void>() {
                    @Override
                    public void write(SeaTunnelRow element) {}

                    @Override
                    public Optional<String> prepareCommit() {
                        return Optional.of("commit-1");
                    }

                    @Override
                    public void abortPrepare() {
                        throw new IllegalStateException("writer-abort-failed");
                    }

                    @Override
                    public void close() {}
                };
        SinkCommitter<String> committer =
                new SinkCommitter<String>() {
                    @Override
                    public List<String> commit(List<String> commitInfos) throws IOException {
                        throw new IOException("commit-failed");
                    }

                    @Override
                    public void abort(List<String> commitInfos) throws IOException {
                        abortedCommitInfos.add(commitInfos);
                        throw new IOException("committer-abort-failed");
                    }
                };
        SeaTunnelSparkDataWriter<String, Void> dataWriter =
                new SeaTunnelSparkDataWriter<>(
                        writer,
                        committer,
                        new MultiTableManager(new CatalogTable[] {table}),
                        1L,
                        context);

        Assertions.assertThrows(IOException.class, dataWriter::commit);

        IllegalStateException abortFailure =
                Assertions.assertThrows(IllegalStateException.class, dataWriter::abort);
        Assertions.assertEquals("writer-abort-failed", abortFailure.getMessage());
        Assertions.assertEquals(1, abortFailure.getSuppressed().length);
        Assertions.assertInstanceOf(IOException.class, abortFailure.getSuppressed()[0]);
        Assertions.assertEquals(
                "committer-abort-failed", abortFailure.getSuppressed()[0].getMessage());
        Assertions.assertEquals(Collections.singletonList("commit-1"), abortedCommitInfos.get(0));

        Assertions.assertThrows(IllegalStateException.class, dataWriter::abort);
        Assertions.assertEquals(Collections.emptyList(), abortedCommitInfos.get(1));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testAbortSkipsTheMessageOfAFailedPartition() throws Exception {
        SinkAggregatedCommitter<String, String> committer = mock(SinkAggregatedCommitter.class);
        when(committer.combine(Collections.singletonList("prepared"))).thenReturn("combined");
        SeaTunnelSink<SeaTunnelRow, Void, String, String> sink = mock(SeaTunnelSink.class);
        when(sink.createAggregatedCommitter()).thenReturn(Optional.of(committer));
        SeaTunnelSparkWriterCommitMessage<String> prepared =
                mock(SeaTunnelSparkWriterCommitMessage.class);
        when(prepared.getMessage()).thenReturn("prepared");
        SeaTunnelBatchWrite<Void, String, String> batchWrite =
                new SeaTunnelBatchWrite<>(sink, new CatalogTable[0], "job", 2);

        // Spark passes null for a partition that failed before it returned its message
        batchWrite.abort(new WriterCommitMessage[] {prepared, null});

        verify(committer).abort(Collections.singletonList("combined"));
    }

    private static class TestDirtyRecordCollector implements DirtyRecordCollector {
        private static final long serialVersionUID = 1L;

        @Override
        public void collect(
                int subTaskIndex,
                Object dirtyRecord,
                Throwable exception,
                String errorMessage,
                CatalogTable catalogTable) {}
    }
}
