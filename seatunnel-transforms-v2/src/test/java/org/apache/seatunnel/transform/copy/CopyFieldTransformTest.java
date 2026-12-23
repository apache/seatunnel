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

package org.apache.seatunnel.transform.copy;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableChangeColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnsEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableDropColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableModifyColumnEvent;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.schema.handler.AlterTableSchemaEventHandler;
import org.apache.seatunnel.api.table.schema.handler.TableSchemaChangeEventDispatcher;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.VectorType;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.common.utils.VectorUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * Verifies copy isolation for mutable field values and preserves timestamp, vector, nested-row, and
 * row metadata semantics across Copy transformations.
 */
public class CopyFieldTransformTest {

    private static final String SOURCE_FIELD = "source_field";
    private static final String COPIED_FIELD = "copied_field";
    private static final String NESTED_TABLE_ID = "nested_table";

    @ParameterizedTest
    @MethodSource("basicTypes")
    void testBasicTypeClone(SeaTunnelDataType<?> dataType, Object value) {
        CatalogTable catalogTable = createCatalogTable(dataType);
        CopyFieldTransform transform = buildTransform(catalogTable);
        Column[] outputColumns = transform.getOutputColumns();
        assertEquals(1, outputColumns.length);
        assertEquals(COPIED_FIELD, outputColumns[0].getName());
        assertEquals(dataType, outputColumns[0].getDataType());

        transform.getProducedCatalogTable();

        SeaTunnelRow result = transform.transform(new SeaTunnelRow(new Object[] {value}));

        assertEquals(value, result.getField(1));
    }

    @Test
    void testBytesClone() {
        byte[] sourceBytes = createSampleBytes();

        CatalogTable catalogTable = createCatalogTable(PrimitiveByteArrayType.INSTANCE);
        CopyFieldTransform transform = buildTransform(catalogTable);
        Column[] outputColumns = transform.getOutputColumns();
        assertEquals(1, outputColumns.length);
        assertEquals(COPIED_FIELD, outputColumns[0].getName());
        assertEquals(PrimitiveByteArrayType.INSTANCE, outputColumns[0].getDataType());

        transform.getProducedCatalogTable();

        SeaTunnelRow result = transform.transform(new SeaTunnelRow(new Object[] {sourceBytes}));

        byte[] copiedBytes = (byte[]) result.getField(1);
        assertNotSame(sourceBytes, copiedBytes);
        assertArrayEquals(createSampleBytes(), copiedBytes);

        sourceBytes[0] = 9;
        assertArrayEquals(createSampleBytes(), copiedBytes);
    }

    @ParameterizedTest
    @MethodSource("vectorTypes")
    void testDenseVectorClone(SeaTunnelDataType<?> dataType) {
        ByteBuffer sourceBuffer = createVectorBuffer(false);
        CatalogTable catalogTable = createCatalogTable(dataType);
        CopyFieldTransform transform = buildTransform(catalogTable);
        Column[] outputColumns = transform.getOutputColumns();
        assertEquals(1, outputColumns.length);
        assertEquals(COPIED_FIELD, outputColumns[0].getName());
        assertEquals(dataType, outputColumns[0].getDataType());

        transform.getProducedCatalogTable();

        SeaTunnelRow result = transform.transform(new SeaTunnelRow(new Object[] {sourceBuffer}));

        ByteBuffer copiedBuffer = (ByteBuffer) result.getField(1);
        assertNotSame(sourceBuffer, copiedBuffer);
        assertArrayEquals(createSampleBytes(), toBytes(copiedBuffer));

        sourceBuffer.put(0, (byte) 9);
        assertArrayEquals(createSampleBytes(), toBytes(copiedBuffer));
    }

    @Test
    void testDenseVectorCloneDirectBuffer() {
        ByteBuffer sourceBuffer = createVectorBuffer(true);

        CatalogTable catalogTable = createCatalogTable(VectorType.VECTOR_BINARY_TYPE);
        CopyFieldTransform transform = buildTransform(catalogTable);
        Column[] outputColumns = transform.getOutputColumns();
        assertEquals(1, outputColumns.length);
        assertEquals(COPIED_FIELD, outputColumns[0].getName());
        assertEquals(VectorType.VECTOR_BINARY_TYPE, outputColumns[0].getDataType());

        transform.getProducedCatalogTable();

        SeaTunnelRow result = transform.transform(new SeaTunnelRow(new Object[] {sourceBuffer}));

        ByteBuffer copiedBuffer = (ByteBuffer) result.getField(1);
        assertNotSame(sourceBuffer, copiedBuffer);
        assertFalse(copiedBuffer.isDirect());
        assertTrue(copiedBuffer.hasArray());
        assertEquals(ByteOrder.LITTLE_ENDIAN, copiedBuffer.order());
        assertArrayEquals(createSampleBytes(), toBytes(copiedBuffer));
    }

    @Test
    void testFloatVectorCloneReadableByVectorUtils() {
        Float[] values = new Float[] {1.5f, -2f, 3.25f};
        ByteBuffer sourceBuffer = VectorUtils.toByteBuffer(values);

        ByteBuffer copiedBuffer = copyVector(VectorType.VECTOR_FLOAT_TYPE, sourceBuffer);

        assertArrayEquals(values, VectorUtils.toFloatArray(copiedBuffer));
        assertEquals(0, sourceBuffer.position());
    }

    @Test
    void testFloat16VectorCloneReadableByVectorUtils() {
        Short[] values = new Short[] {1, -2, 300};
        ByteBuffer sourceBuffer = VectorUtils.toByteBuffer(values);

        ByteBuffer copiedBuffer = copyVector(VectorType.VECTOR_FLOAT16_TYPE, sourceBuffer);

        assertArrayEquals(values, VectorUtils.toShortArray(copiedBuffer));
    }

    @Test
    void testBinaryVectorCloneExposesBackingArray() {
        byte[] bytes = createSampleBytes();

        ByteBuffer copiedBuffer = copyVector(VectorType.VECTOR_BINARY_TYPE, ByteBuffer.wrap(bytes));

        assertTrue(copiedBuffer.hasArray());
        assertArrayEquals(createSampleBytes(), copiedBuffer.array());
    }

    @Test
    void testDenseVectorCloneCopiesWholeBufferFromNonZeroPosition() {
        Float[] values = new Float[] {1.5f, -2f, 3.25f};
        ByteBuffer sourceBuffer = VectorUtils.toByteBuffer(values);
        sourceBuffer.getFloat();

        ByteBuffer copiedBuffer = copyVector(VectorType.VECTOR_FLOAT_TYPE, sourceBuffer);

        assertEquals(0, copiedBuffer.position());
        assertEquals(12, copiedBuffer.limit());
        assertEquals(12, copiedBuffer.capacity());
        assertArrayEquals(values, VectorUtils.toFloatArray(copiedBuffer));
        assertEquals(4, sourceBuffer.position());
    }

    @Test
    void testSparseVectorClone() {
        Map<Integer, Float> sourceVector = new HashMap<>();
        sourceVector.put(1, 0.5f);
        sourceVector.put(3, 1.0f);

        CatalogTable catalogTable = createCatalogTable(VectorType.VECTOR_SPARSE_FLOAT_TYPE);
        CopyFieldTransform transform = buildTransform(catalogTable);
        Column[] outputColumns = transform.getOutputColumns();
        assertEquals(1, outputColumns.length);
        assertEquals(COPIED_FIELD, outputColumns[0].getName());
        assertEquals(VectorType.VECTOR_SPARSE_FLOAT_TYPE, outputColumns[0].getDataType());

        transform.getProducedCatalogTable();

        SeaTunnelRow result = transform.transform(new SeaTunnelRow(new Object[] {sourceVector}));

        Map<Integer, Float> copiedVector = (Map<Integer, Float>) result.getField(1);
        assertNotSame(sourceVector, copiedVector);
        assertEquals(2, copiedVector.size());
        assertEquals(0.5f, copiedVector.get(1));
        assertEquals(1.0f, copiedVector.get(3));

        sourceVector.put(1, 9.0f);
        sourceVector.put(5, 2.0f);

        assertEquals(0.5f, copiedVector.get(1));
        assertEquals(1.0f, copiedVector.get(3));
        assertEquals(2, copiedVector.size());
    }

    @Test
    void testArrayClone() {
        Integer[] sourceValues = new Integer[] {1, 2, 3};
        SeaTunnelRow nestedRow = createNestedRow(sourceValues, NESTED_TABLE_ID);
        SeaTunnelRow[] sourceArray = new SeaTunnelRow[] {nestedRow};

        SeaTunnelDataType<?> arrayType = ArrayType.of(createSimpleNestedRowType());
        CatalogTable catalogTable = createCatalogTable(arrayType);
        CopyFieldTransform transform = buildTransform(catalogTable);
        Column[] outputColumns = transform.getOutputColumns();
        assertEquals(1, outputColumns.length);
        assertEquals(COPIED_FIELD, outputColumns[0].getName());
        assertEquals(arrayType, outputColumns[0].getDataType());

        transform.getProducedCatalogTable();

        SeaTunnelRow result = transform.transform(new SeaTunnelRow(new Object[] {sourceArray}));

        SeaTunnelRow[] copiedArray = (SeaTunnelRow[]) result.getField(1);
        assertNotSame(sourceArray, copiedArray);
        assertNotSame(sourceArray[0], copiedArray[0]);
        Integer[] copiedValues = (Integer[]) copiedArray[0].getField(0);
        assertArrayEquals(new Integer[] {1, 2, 3}, copiedValues);

        sourceValues[0] = 9;
        assertArrayEquals(new Integer[] {1, 2, 3}, copiedValues);
    }

    @Test
    void testMapClone() {
        Integer[] sourceValues = new Integer[] {1, 2, 3};
        SeaTunnelRow nestedRow = createNestedRow(sourceValues, NESTED_TABLE_ID);
        Map<String, SeaTunnelRow> sourceMap = new HashMap<>();
        sourceMap.put("key", nestedRow);

        SeaTunnelDataType<?> mapType =
                new MapType<>(BasicType.STRING_TYPE, createSimpleNestedRowType());
        CatalogTable catalogTable = createCatalogTable(mapType);
        CopyFieldTransform transform = buildTransform(catalogTable);
        Column[] outputColumns = transform.getOutputColumns();
        assertEquals(1, outputColumns.length);
        assertEquals(COPIED_FIELD, outputColumns[0].getName());
        assertEquals(mapType, outputColumns[0].getDataType());

        transform.getProducedCatalogTable();

        SeaTunnelRow result = transform.transform(new SeaTunnelRow(new Object[] {sourceMap}));

        Map<String, SeaTunnelRow> copiedMap = (Map<String, SeaTunnelRow>) result.getField(1);
        assertNotSame(sourceMap, copiedMap);
        assertNotSame(sourceMap.get("key"), copiedMap.get("key"));
        Integer[] copiedValues = (Integer[]) copiedMap.get("key").getField(0);
        assertArrayEquals(new Integer[] {1, 2, 3}, copiedValues);

        sourceValues[0] = 7;
        assertArrayEquals(new Integer[] {1, 2, 3}, copiedValues);
    }

    @Test
    void testRowClone() {
        Integer[] sourceArray = new Integer[] {1, 2, 3};
        Map<String, Integer> sourceMap = new HashMap<>();
        sourceMap.put("a", 10);
        SeaTunnelRow nestedRow = new SeaTunnelRow(new Object[] {sourceArray, sourceMap});

        CatalogTable catalogTable = createCatalogTable(createRecursiveRowType());
        CopyFieldTransform transform = buildTransform(catalogTable);
        Column[] outputColumns = transform.getOutputColumns();
        assertEquals(1, outputColumns.length);
        assertEquals(COPIED_FIELD, outputColumns[0].getName());
        assertEquals(createRecursiveRowType(), outputColumns[0].getDataType());

        transform.getProducedCatalogTable();

        SeaTunnelRow result = transform.transform(new SeaTunnelRow(new Object[] {nestedRow}));

        SeaTunnelRow copiedRow = (SeaTunnelRow) result.getField(1);
        Integer[] copiedArray = (Integer[]) copiedRow.getField(0);
        Map<String, Integer> copiedMap = (Map<String, Integer>) copiedRow.getField(1);

        assertNotSame(nestedRow, copiedRow);
        assertNotSame(sourceArray, copiedArray);
        assertNotSame(sourceMap, copiedMap);
        assertArrayEquals(new Integer[] {1, 2, 3}, copiedArray);
        assertEquals(10, copiedMap.get("a"));
    }

    @Test
    void testNullClone() {
        CatalogTable catalogTable = createCatalogTable(BasicType.STRING_TYPE);
        CopyFieldTransform transform = buildTransform(catalogTable);
        Column[] outputColumns = transform.getOutputColumns();
        assertEquals(1, outputColumns.length);
        assertEquals(COPIED_FIELD, outputColumns[0].getName());
        assertEquals(BasicType.STRING_TYPE, outputColumns[0].getDataType());

        transform.getProducedCatalogTable();

        SeaTunnelRow result = transform.transform(new SeaTunnelRow(new Object[] {null}));

        assertNull(result.getField(1));
    }

    @Test
    void denseVectorCloneShouldFailForNonByteBufferValue() {
        CopyFieldTransform transform =
                buildTransform(createCatalogTable(VectorType.VECTOR_FLOAT_TYPE));
        transform.getProducedCatalogTable();

        SeaTunnelRuntimeException exception =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () ->
                                transform.transform(
                                        new SeaTunnelRow(new Object[] {createSampleBytes()})));

        assertEquals(
                "ErrorCode:[COMMON-07], ErrorDescription:['Copy' unsupported data type 'FLOAT_VECTOR' of 'copied_field']",
                exception.getMessage());
    }

    @Test
    void sparseVectorCloneShouldFailForNonMapValue() {
        CopyFieldTransform transform =
                buildTransform(createCatalogTable(VectorType.VECTOR_SPARSE_FLOAT_TYPE));
        transform.getProducedCatalogTable();

        SeaTunnelRuntimeException exception =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> transform.transform(new SeaTunnelRow(new Object[] {"not a map"})));

        assertEquals(
                "ErrorCode:[COMMON-07], ErrorDescription:['Copy' unsupported data type 'SPARSE_FLOAT_VECTOR' of 'copied_field']",
                exception.getMessage());
    }

    /** The sink still replays the event on the old output after Copy receives the new input. */
    @Test
    void testAppendAfterUpstreamHandoffReplaysBeforeCopiedColumn() {
        CatalogTable initial = createCatalogTable(BasicType.STRING_TYPE);
        CopyFieldTransform transform = buildTransform(initial);
        TableSchema before = transform.getProducedCatalogTable().getTableSchema();
        AlterTableAddColumnEvent add =
                AlterTableAddColumnEvent.add(
                        initial.getTableId(),
                        PhysicalColumn.of("country", BasicType.STRING_TYPE, 32L, true, null, null));
        TableSchema changed =
                new AlterTableSchemaEventHandler().reset(initial.getTableSchema()).apply(add);
        CatalogTable upstream =
                CatalogTable.of(
                        initial.getTableId(),
                        changed,
                        initial.getOptions(),
                        initial.getPartitionKeys(),
                        initial.getComment());
        add.setChangeAfter(upstream);
        transform.setInputCatalogTable(upstream);

        SchemaChangeEvent mapped = transform.mapSchemaChangeEvent(add);

        assertEquals(SOURCE_FIELD, ((AlterTableAddColumnEvent) mapped).getAfterColumn());
        assertNull(add.getAfterColumn());
        TableSchema replayed = new AlterTableSchemaEventHandler().reset(before).apply(mapped);
        assertEquals(transform.getProducedCatalogTable().getTableSchema(), replayed);
        assertEquals(replayed, mapped.getChangeAfter().getTableSchema());
        assertArrayEquals(
                new String[] {SOURCE_FIELD, "country", COPIED_FIELD}, replayed.getFieldNames());
    }

    /** A rejected drop must leave both the output schema and the row mapping usable. */
    @Test
    void testRejectedSourceDropKeepsPreviousSchema() {
        CatalogTable initial = createCatalogTable(BasicType.STRING_TYPE);
        CopyFieldTransform transform = buildTransform(initial);
        TableSchema before = transform.getProducedCatalogTable().getTableSchema();
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () ->
                        transform.mapSchemaChangeEvent(
                                new AlterTableDropColumnEvent(initial.getTableId(), SOURCE_FIELD)));
        assertEquals(before, transform.getProducedCatalogTable().getTableSchema());
        assertArrayEquals(
                new Object[] {"Alice", "Alice"},
                transform.map(new SeaTunnelRow(new Object[] {"Alice"})).getFields());
    }

    /** A single source type change requires two column changes in the sink. */
    @Test
    void testSourceTypeChangeReplaysOnBothColumns() {
        CatalogTable initial = createCatalogTable(BasicType.STRING_TYPE);
        CopyFieldTransform transform = buildTransform(initial);
        TableSchema before = transform.getProducedCatalogTable().getTableSchema();
        SchemaChangeEvent mapped =
                transform.mapSchemaChangeEvent(
                        AlterTableModifyColumnEvent.modify(
                                initial.getTableId(),
                                PhysicalColumn.of(
                                        SOURCE_FIELD, BasicType.INT_TYPE, 0L, true, null, null)));

        assertEquals(2, ((AlterTableColumnsEvent) mapped).getEvents().size());
        TableSchema replayed = new AlterTableSchemaEventHandler().reset(before).apply(mapped);
        assertEquals(transform.getProducedCatalogTable().getTableSchema(), replayed);
        assertEquals(BasicType.INT_TYPE, replayed.getColumn(COPIED_FIELD).getDataType());
    }

    /** JDBC needs the native type for MySQL replay and the scale for type conversion. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCopyPreservesDateTimePrecisionOnWidening(boolean existingDestination) {
        CatalogTable base = createCatalogTable(LocalTimeType.LOCAL_DATE_TIME_TYPE);
        CatalogTable input =
                existingDestination
                        ? withColumns(
                                base, dateTimeColumn(3), dateTimeColumn(3).rename(COPIED_FIELD))
                        : withColumns(base, dateTimeColumn(3));
        CopyFieldTransform copy = buildTransform(input);
        Column initial = copy.getProducedCatalogTable().getTableSchema().getColumn(COPIED_FIELD);
        assertEquals(3, initial.getScale());
        assertEquals("DATETIME(3)", initial.getSourceType());

        AlterTableModifyColumnEvent widen =
                AlterTableModifyColumnEvent.modify(input.getTableId(), dateTimeColumn(6));
        widen.setSourceDialectName("MySQL");
        SchemaChangeEvent translated = assertReplay(copy, widen, SOURCE_FIELD, COPIED_FIELD);
        assertTrue(translated instanceof AlterTableColumnsEvent);
        AlterTableColumnsEvent mapped = (AlterTableColumnsEvent) translated;
        assertEquals(2, mapped.getEvents().size());
        AlterTableModifyColumnEvent destination =
                (AlterTableModifyColumnEvent) mapped.getEvents().get(1);
        assertEquals(COPIED_FIELD, destination.getColumn().getName());
        assertEquals(6, destination.getColumn().getScale());
        assertEquals("DATETIME(6)", destination.getColumn().getSourceType());
        assertEquals("MySQL", destination.getSourceDialectName());
        assertFalse(destination.getColumn().isNullable());
        if (existingDestination) {
            assertEquals(3, input.getTableSchema().getColumn(COPIED_FIELD).getScale());
        }
    }

    /**
     * A colliding input supplies the position, while the copied value needs the source precision.
     */
    @Test
    void testCollisionMovesCopyWithoutNarrowingDateTime() {
        CatalogTable input =
                withColumns(
                        createCatalogTable(LocalTimeType.LOCAL_DATE_TIME_TYPE), dateTimeColumn(6));
        CopyFieldTransform copy = buildTransform(input);
        AlterTableAddColumnEvent add =
                AlterTableAddColumnEvent.addFirst(
                        input.getTableId(), dateTimeColumn(0).rename(COPIED_FIELD));
        add.setSourceDialectName("MySQL");
        AlterTableModifyColumnEvent move =
                (AlterTableModifyColumnEvent) assertReplay(copy, add, COPIED_FIELD, SOURCE_FIELD);
        assertTrue(move.isFirst());
        assertEquals(6, move.getColumn().getScale());
        assertEquals("DATETIME(6)", move.getColumn().getSourceType());
        assertEquals("MySQL", move.getSourceDialectName());
        assertEquals(0, add.getColumn().getScale());
    }

    private static PhysicalColumn dateTimeColumn(int scale) {
        return PhysicalColumn.of(
                SOURCE_FIELD,
                LocalTimeType.LOCAL_DATE_TIME_TYPE,
                20L + scale,
                scale,
                false,
                null,
                null,
                "DATETIME(" + scale + ")",
                Collections.emptyMap());
    }

    /** The second move must use the layout produced by the first grouped event. */
    @Test
    void testGroupedAppendAndMovesReplayInOrder() {
        CatalogTable input = createCatalogTable(BasicType.STRING_TYPE);
        TableIdentifier id = input.getTableId();
        CopyFieldTransform copy = buildTransform(input);
        AlterTableColumnsEvent changes =
                new AlterTableColumnsEvent(id)
                        .addEvent(AlterTableAddColumnEvent.add(id, stringColumn("city")))
                        .addEvent(AlterTableAddColumnEvent.add(id, stringColumn("country")))
                        .addEvent(
                                AlterTableModifyColumnEvent.modifyFirst(id, stringColumn("city")));
        changes.setJobId("copy-job");
        changes.setStatement(
                "ALTER TABLE orders ADD city VARCHAR(32) FIRST, ADD country VARCHAR(32)");
        SchemaChangeEvent mapped =
                assertReplay(copy, changes, "city", SOURCE_FIELD, "country", COPIED_FIELD);
        assertTrue(mapped instanceof AlterTableColumnsEvent);
        assertEquals("copy-job", ((AlterTableColumnsEvent) mapped).getJobId());
        assertEquals(changes.getStatement(), ((AlterTableColumnsEvent) mapped).getStatement());
        assertReplay(
                copy,
                AlterTableModifyColumnEvent.modifyAfter(id, stringColumn("city"), "country"),
                SOURCE_FIELD,
                "country",
                "city",
                COPIED_FIELD);
        assertArrayEquals(
                new Object[] {"Alice", "FR", "Paris", "Alice"},
                copy.map(new SeaTunnelRow(new Object[] {"Alice", "FR", "Paris"})).getFields());
    }

    /** An existing destination must move once and continue to take its value from the source. */
    @Test
    void testDestinationCollisionMovesExistingColumn() {
        CatalogTable input = createCatalogTable(BasicType.STRING_TYPE);
        CopyFieldTransform copy = buildTransform(input);
        SchemaChangeEvent mapped =
                assertReplay(
                        copy,
                        AlterTableAddColumnEvent.addFirst(
                                input.getTableId(), stringColumn(COPIED_FIELD)),
                        COPIED_FIELD,
                        SOURCE_FIELD);
        assertTrue(mapped instanceof AlterTableModifyColumnEvent);
        assertTrue(((AlterTableModifyColumnEvent) mapped).isFirst());
        assertArrayEquals(
                new Object[] {"Alice", "Alice"},
                copy.map(new SeaTunnelRow(new Object[] {"raw", "Alice"})).getFields());
        assertReplay(
                copy,
                new AlterTableDropColumnEvent(input.getTableId(), COPIED_FIELD),
                SOURCE_FIELD,
                COPIED_FIELD);
    }

    /** A restore can reorder the input but must remain a runtime-only event at the sink. */
    @Test
    void testRestoreRefreshesRuntimeLayoutWithoutAlter() {
        CatalogTable input = createCatalogTable(BasicType.STRING_TYPE);
        CopyFieldTransform copy = buildTransform(input);
        CatalogTable restored =
                withColumns(input, stringColumn("country"), stringColumn(SOURCE_FIELD));
        RestoreTableSchemaEvent restore = new RestoreTableSchemaEvent(restored);
        Assertions.assertSame(
                restore, assertReplay(copy, restore, "country", SOURCE_FIELD, COPIED_FIELD));
        assertArrayEquals(
                new Object[] {"FR", "Alice", "Alice"},
                copy.map(new SeaTunnelRow(new Object[] {"FR", "Alice"})).getFields());
    }

    @Test
    void testRejectedChangesLeaveNextEventReplayable() {
        CatalogTable input = createCatalogTable(BasicType.STRING_TYPE);
        TableIdentifier id = input.getTableId();
        CopyFieldTransform copy = buildTransform(input);
        TableSchema before = copy.getProducedCatalogTable().getTableSchema();
        SeaTunnelRuntimeException rename =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () ->
                                copy.mapSchemaChangeEvent(
                                        AlterTableChangeColumnEvent.change(
                                                id, SOURCE_FIELD, stringColumn("renamed"))));
        assertTrue(rename.getMessage().contains(SOURCE_FIELD));
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () -> copy.setInputCatalogTable(withColumns(input, stringColumn("renamed"))));
        assertEquals(before, copy.getProducedCatalogTable().getTableSchema());

        AlterTableColumnsEvent replace =
                new AlterTableColumnsEvent(id)
                        .addEvent(new AlterTableDropColumnEvent(id, SOURCE_FIELD))
                        .addEvent(AlterTableAddColumnEvent.add(id, stringColumn(SOURCE_FIELD)));
        IllegalArgumentException replacement =
                Assertions.assertThrows(
                        IllegalArgumentException.class, () -> copy.mapSchemaChangeEvent(replace));
        assertTrue(replacement.getMessage().contains(SOURCE_FIELD));

        // Even a valid post-change catalog cannot make a missing AFTER anchor replayable.
        AlterTableAddColumnEvent invalid =
                AlterTableAddColumnEvent.addAfter(id, stringColumn("city"), "missing");
        invalid.setChangeAfter(
                withColumns(input, stringColumn(SOURCE_FIELD), stringColumn("city")));
        IllegalArgumentException anchor =
                Assertions.assertThrows(
                        IllegalArgumentException.class, () -> copy.mapSchemaChangeEvent(invalid));
        assertTrue(anchor.getMessage().contains("missing"));
        assertEquals(before, copy.getProducedCatalogTable().getTableSchema());
        assertReplay(
                copy,
                AlterTableAddColumnEvent.add(id, stringColumn("country")),
                SOURCE_FIELD,
                "country",
                COPIED_FIELD);
    }

    /** Column replay cannot rewrite the table's key metadata. Reject the entire group. */
    @Test
    void testGroupedChangeCannotRenamePrimaryKey() {
        TableIdentifier id = TableIdentifier.of("catalog", TablePath.of("shop", "orders"));
        TableSchema schema =
                TableSchema.builder()
                        .column(stringColumn("id"))
                        .column(stringColumn(SOURCE_FIELD))
                        .primaryKey(PrimaryKey.of("pk", Collections.singletonList("id")))
                        .build();
        CopyFieldTransform copy =
                buildTransform(
                        CatalogTable.of(
                                id,
                                schema,
                                Collections.emptyMap(),
                                Collections.emptyList(),
                                "orders"));
        TableSchema before = copy.getProducedCatalogTable().getTableSchema();
        AlterTableColumnsEvent changes =
                new AlterTableColumnsEvent(id)
                        .addEvent(AlterTableAddColumnEvent.add(id, stringColumn("city")))
                        .addEvent(
                                AlterTableChangeColumnEvent.change(
                                        id, "id", stringColumn("order_id")));
        IllegalArgumentException error =
                Assertions.assertThrows(
                        IllegalArgumentException.class, () -> copy.mapSchemaChangeEvent(changes));
        assertTrue(error.getMessage().contains("id"));
        assertEquals(before, copy.getProducedCatalogTable().getTableSchema());
    }

    private static Column stringColumn(String name) {
        return PhysicalColumn.of(name, BasicType.STRING_TYPE, 32L, true, null, null);
    }

    private static CatalogTable withColumns(CatalogTable input, Column... columns) {
        TableSchema schema = TableSchema.builder().columns(Arrays.asList(columns)).build();
        return CatalogTable.of(
                input.getTableId(),
                schema,
                input.getOptions(),
                input.getPartitionKeys(),
                input.getComment());
    }

    private static SchemaChangeEvent assertReplay(
            CopyFieldTransform copy, SchemaChangeEvent event, String... expectedNames) {
        TableSchema previous = copy.getProducedCatalogTable().getTableSchema();
        SchemaChangeEvent mapped = copy.mapSchemaChangeEvent(event);
        Assertions.assertNotNull(mapped);
        TableSchema replayed = new TableSchemaChangeEventDispatcher().reset(previous).apply(mapped);
        assertArrayEquals(expectedNames, replayed.getFieldNames());
        assertEquals(copy.getProducedCatalogTable().getTableSchema(), replayed);
        assertEquals(replayed, mapped.getChangeAfter().getTableSchema());
        return mapped;
    }

    private static Stream<Arguments> basicTypes() {
        return Stream.of(
                arguments(BasicType.STRING_TYPE, "copy test"),
                arguments(BasicType.BOOLEAN_TYPE, true),
                arguments(BasicType.BYTE_TYPE, (byte) 7),
                arguments(BasicType.SHORT_TYPE, (short) 11),
                arguments(BasicType.INT_TYPE, 13),
                arguments(BasicType.LONG_TYPE, 17L),
                arguments(BasicType.FLOAT_TYPE, 1.5f),
                arguments(BasicType.DOUBLE_TYPE, 2.5d),
                arguments(new DecimalType(38, 18), new BigDecimal("12345.678901234567890123")),
                arguments(LocalTimeType.LOCAL_DATE_TYPE, LocalDate.of(2024, 1, 1)),
                arguments(LocalTimeType.LOCAL_TIME_TYPE, LocalTime.of(10, 20, 30)),
                arguments(
                        LocalTimeType.LOCAL_DATE_TIME_TYPE,
                        LocalDateTime.of(2024, 1, 1, 10, 20, 30)),
                arguments(
                        LocalTimeType.OFFSET_DATE_TIME_TYPE,
                        OffsetDateTime.of(2024, 1, 1, 10, 20, 30, 0, ZoneOffset.UTC)));
    }

    private static Stream<Arguments> vectorTypes() {
        return Stream.of(
                arguments(VectorType.VECTOR_BINARY_TYPE),
                arguments(VectorType.VECTOR_FLOAT_TYPE),
                arguments(VectorType.VECTOR_FLOAT16_TYPE),
                arguments(VectorType.VECTOR_BFLOAT16_TYPE));
    }

    private static byte[] createSampleBytes() {
        return new byte[] {1, 2, 3, 4};
    }

    private static ByteBuffer createVectorBuffer(boolean direct) {
        ByteBuffer buffer = direct ? ByteBuffer.allocateDirect(4) : ByteBuffer.allocate(4);
        buffer.order(ByteOrder.LITTLE_ENDIAN);
        buffer.put(createSampleBytes());
        buffer.flip();
        return buffer;
    }

    private static SeaTunnelRow createNestedRow(Integer[] value, String tableId) {
        SeaTunnelRow nestedRow = new SeaTunnelRow(new Object[] {value});
        nestedRow.setTableId(tableId);
        return nestedRow;
    }

    private static SeaTunnelRowType createSimpleNestedRowType() {
        return new SeaTunnelRowType(
                new String[] {"nested_values"}, new SeaTunnelDataType[] {ArrayType.INT_ARRAY_TYPE});
    }

    private static SeaTunnelRowType createRecursiveRowType() {
        return new SeaTunnelRowType(
                new String[] {"nested_array", "nested_map"},
                new SeaTunnelDataType[] {
                    ArrayType.INT_ARRAY_TYPE,
                    new MapType<>(BasicType.STRING_TYPE, BasicType.INT_TYPE)
                });
    }

    private static ByteBuffer copyVector(SeaTunnelDataType<?> dataType, ByteBuffer sourceBuffer) {
        CopyFieldTransform transform = buildTransform(createCatalogTable(dataType));
        transform.getProducedCatalogTable();
        SeaTunnelRow result = transform.transform(new SeaTunnelRow(new Object[] {sourceBuffer}));
        return (ByteBuffer) result.getField(1);
    }

    private static byte[] toBytes(ByteBuffer buffer) {
        ByteBuffer duplicate = buffer.duplicate();
        byte[] bytes = new byte[duplicate.remaining()];
        duplicate.get(bytes);
        return bytes;
    }

    private static CatalogTable createCatalogTable(SeaTunnelDataType<?> sourceFieldType) {
        TableSchema tableSchema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        SOURCE_FIELD, sourceFieldType, 1L, false, null, null))
                        .build();
        return CatalogTable.of(
                TableIdentifier.of("catalog", TablePath.DEFAULT),
                tableSchema,
                Collections.emptyMap(),
                Collections.emptyList(),
                "copy supported type test");
    }

    private static CopyFieldTransform buildTransform(CatalogTable catalogTable) {
        return new CopyFieldTransform(
                CopyTransformConfig.of(ReadonlyConfig.fromMap(buildCopyConfig())), catalogTable);
    }

    private static Map<String, Object> buildCopyConfig() {
        Map<String, Object> configMap = new HashMap<>();
        Map<String, String> fields = new HashMap<>();
        fields.put(COPIED_FIELD, SOURCE_FIELD);
        configMap.put(CopyTransformConfig.FIELDS.key(), fields);
        return configMap;
    }
}
