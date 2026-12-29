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

package org.apache.seatunnel.connectors.seatunnel.common.source.arrow.reader;

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;
import org.apache.seatunnel.shade.org.apache.arrow.memory.RootAllocator;
import org.apache.seatunnel.shade.org.apache.arrow.vector.FieldVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.seatunnel.shade.org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.seatunnel.shade.org.apache.arrow.vector.types.Types;
import org.apache.seatunnel.shade.org.apache.arrow.vector.util.Text;

import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.connectors.seatunnel.common.source.arrow.converter.Converter;
import org.apache.seatunnel.connectors.seatunnel.common.source.arrow.converter.DefaultConverter;

import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.function.Function;

@Slf4j
public class ArrowToSeatunnelRowReader implements AutoCloseable {

    private final SeaTunnelDataType<?>[] seaTunnelDataTypes;
    private int offsetInRowBatch = 0;
    private int readRowCount = 0;
    private List<FieldVector> fieldVectors;
    private VectorSchemaRoot root;
    private ArrowStreamReader arrowStreamReader;
    private RootAllocator rootAllocator;
    private final Map<String, Integer> fieldIndexMap = new HashMap<>();
    private final List<SeaTunnelRow> seatunnelRowBatch = new ArrayList<>();
    private static final List<Converter> converters = new ArrayList<>();
    private final DefaultConverter defaultConverter = new DefaultConverter();
    /**
     * Converter resolved for each vector type. The SPI lookup only depends on the vector type, so
     * it is done once instead of once per value.
     */
    private final Map<Types.MinorType, Converter> converterCache =
            new EnumMap<>(Types.MinorType.class);
    /**
     * Generic conversion plan of each column, keyed by field index. It only depends on the column
     * type, so a map, array or struct column reuses one plan for every value of every batch.
     */
    private final Map<Integer, Map<String, Function>> genericsConvertersCache = new HashMap<>();

    private final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd");
    private final DateTimeFormatter TIME_FORMATTER = DateTimeFormatter.ofPattern("HH:mm:ss");
    private final DateTimeFormatter DATETIME_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    static {
        ServiceLoader.load(Converter.class).forEach(converters::add);
    }

    public ArrowToSeatunnelRowReader(byte[] byteArray, SeaTunnelRowType seaTunnelRowType) {
        this.seaTunnelDataTypes = seaTunnelRowType.getFieldTypes();
        initFieldIndexMap(seaTunnelRowType);
        initArrowReader(byteArray);
    }

    /**
     * Creates a reader with prebuilt Arrow resources.
     *
     * <p>The constructor keeps close-order regression tests focused on resource ownership while
     * preserving the production byte-array constructor as the normal entry point. It skips
     * initArrowReader(byte[]) on purpose, so it must never be promoted to a production entry point:
     * hasNext()/next() are only safe after readArrow() ran against real stream state.
     */
    @VisibleForTesting
    ArrowToSeatunnelRowReader(
            ArrowStreamReader arrowStreamReader,
            RootAllocator rootAllocator,
            SeaTunnelRowType seaTunnelRowType) {
        // Take ownership of the caller-supplied resources before any schema processing that
        // can throw, so close() stays able to release them even if initialization fails.
        this.arrowStreamReader = arrowStreamReader;
        this.rootAllocator = rootAllocator;
        this.seaTunnelDataTypes = seaTunnelRowType.getFieldTypes();
        initFieldIndexMap(seaTunnelRowType);
    }

    private void initFieldIndexMap(SeaTunnelRowType seaTunnelRowType) {
        for (int i = 0; i < seaTunnelRowType.getFieldNames().length; i++) {
            fieldIndexMap.put(seaTunnelRowType.getFieldNames()[i], i);
        }
    }

    private void initArrowReader(byte[] byteArray) {
        this.rootAllocator = new RootAllocator(Integer.MAX_VALUE);
        this.arrowStreamReader =
                new ArrowStreamReader(new ByteArrayInputStream(byteArray), rootAllocator);
    }

    public ArrowToSeatunnelRowReader readArrow() {
        try {
            this.root = arrowStreamReader.getVectorSchemaRoot();
            while (arrowStreamReader.loadNextBatch()) {
                this.fieldVectors = root.getFieldVectors();
                if (fieldVectors.isEmpty() || root.getRowCount() == 0) {
                    log.debug("one batch in arrow has no data.");
                    continue;
                }
                log.info("one batch in arrow row count size '{}'", root.getRowCount());
                int batchRowCount = root.getRowCount();
                for (int i = 0; i < batchRowCount; i++) {
                    seatunnelRowBatch.add(new SeaTunnelRow(this.seaTunnelDataTypes.length));
                }
                convertSeatunnelRow(batchRowCount, readRowCount);
                this.readRowCount += batchRowCount;
            }
            return this;
        } catch (IOException e) {
            throw new RuntimeException(e);
        } finally {
            close();
        }
    }

    public boolean hasNext() {
        return offsetInRowBatch < readRowCount;
    }

    public SeaTunnelRow next() {
        if (!hasNext()) {
            throw new IllegalStateException("no more rows to read.");
        }
        return seatunnelRowBatch.get(offsetInRowBatch++);
    }

    /**
     * Fills the rows of the batch currently loaded into {@link #root}.
     *
     * <p>Two index spaces meet here. The field vectors hold only the loaded batch, so they are
     * indexed from 0 and carry {@code batchRowCount} values. {@link #seatunnelRowBatch} is
     * cumulative across every batch read so far, so the row for vector index {@code i} sits at
     * {@code rowOffset + i}.
     *
     * <p>Called once per loaded batch, after that batch's rows have been appended to {@link
     * #seatunnelRowBatch} and before {@link #readRowCount} advances past them.
     *
     * @param batchRowCount row count of the loaded batch, from {@code root.getRowCount()}
     * @param rowOffset index in {@link #seatunnelRowBatch} at which the loaded batch begins
     */
    private void convertSeatunnelRow(int batchRowCount, int rowOffset) {
        for (FieldVector fieldVector : fieldVectors) {
            // arrow field not in the Seatunnel Schema field, skip it
            Integer fieldIndex = fieldIndexMap.get(fieldVector.getField().getName());
            if (fieldIndex == null) {
                continue;
            }
            Types.MinorType minorType = fieldVector.getMinorType();
            SeaTunnelDataType<?> seaTunnelDataType = seaTunnelDataTypes[fieldIndex];
            if (seaTunnelDataType == null) {
                throw new IllegalArgumentException("seaTunnelDataType cannot be null");
            }
            SqlType sqlType = seaTunnelDataType.getSqlType();
            // The converter and the generic conversion plan of a column only depend on its
            // type, so they are resolved once per column and reused for every value.
            Converter converter = converterFor(minorType);
            // The default converter reads the generic object itself and never consumes the
            // per-column conversion plans, so they are only built for a converter that does.
            Map<String, Function> genericsConverters =
                    converter == defaultConverter
                            ? null
                            : genericsConverters(fieldIndex, seaTunnelDataType);
            for (int i = 0; i < batchRowCount; i++) {
                Object fieldValue =
                        convertArrowData(
                                i, converter, fieldVector, seaTunnelDataType, genericsConverters);
                fieldValue = convertSeatunnelRowValue(sqlType, minorType, fieldValue);
                seatunnelRowBatch.get(rowOffset + i).setField(fieldIndex, fieldValue);
            }
        }
    }

    /**
     * Resolves the converter of a vector type, caching the SPI lookup because every value of the
     * same column would otherwise repeat the same scan of {@link #converters}.
     *
     * @param minorType Arrow type of the field vector
     * @return the supporting converter, or {@link #defaultConverter} when none supports the type
     */
    private Converter converterFor(Types.MinorType minorType) {
        Converter cached = converterCache.get(minorType);
        if (cached != null) {
            return cached;
        }
        Converter resolved = defaultConverter;
        for (Converter converter : converters) {
            if (converter.support(minorType)) {
                resolved = converter;
                break;
            }
        }
        converterCache.put(minorType, resolved);
        return resolved;
    }

    public int getReadRowCount() {
        return readRowCount;
    }

    private Object convertSeatunnelRowValue(
            SqlType currentType, Types.MinorType minorType, Object fieldValue) {
        switch (currentType) {
            case TINYINT:
                if (fieldValue instanceof Boolean) {
                    return (byte) ((Boolean) fieldValue ? 1 : 0);
                }
                return fieldValue;
            case STRING:
            case JSON:
                if (fieldValue instanceof byte[]) {
                    return new String((byte[]) fieldValue);
                } else if (fieldValue instanceof Text) {
                    return ((Text) fieldValue).toString();
                } else {
                    return fieldValue;
                }
            case DECIMAL:
                if (fieldValue instanceof String) {
                    return new BigDecimal((String) fieldValue);
                } else if (fieldValue instanceof Text) {
                    return new BigDecimal(((Text) fieldValue).toString());
                } else {
                    return fieldValue;
                }
            case DATE:
                if (fieldValue instanceof Integer) {
                    return LocalDate.ofEpochDay((Integer) fieldValue);
                } else if (fieldValue instanceof Long) {
                    return LocalDate.ofEpochDay((Long) fieldValue);
                } else if (fieldValue instanceof String) {
                    return LocalDate.parse((String) fieldValue, DATE_FORMATTER);
                } else if (fieldValue instanceof Text) {
                    return LocalDate.parse(((Text) fieldValue).toString(), DATE_FORMATTER);
                } else if (fieldValue instanceof LocalDateTime) {
                    return ((LocalDateTime) fieldValue).toLocalDate();
                } else {
                    return fieldValue;
                }
            case TIME:
                if (fieldValue instanceof Integer) {
                    return LocalTime.ofSecondOfDay((Integer) fieldValue);
                } else if (fieldValue instanceof Long) {
                    return Instant.ofEpochMilli((Long) fieldValue)
                            .atZone(ZoneId.systemDefault())
                            .toLocalDateTime()
                            .toLocalTime();
                } else if (fieldValue instanceof String) {
                    return LocalTime.parse((String) fieldValue, TIME_FORMATTER);
                } else if (fieldValue instanceof Text) {
                    return LocalTime.parse(((Text) fieldValue).toString(), TIME_FORMATTER);
                } else {
                    return fieldValue;
                }
            case TIMESTAMP:
                if (fieldValue instanceof Long) {
                    // this TIMESTAMP value may be  SECOND not  milliseconds
                    if (Types.MinorType.TIMESTAMPSEC == minorType
                            || Types.MinorType.TIMESTAMPSECTZ == minorType) {
                        return Instant.ofEpochSecond((Long) fieldValue)
                                .atZone(ZoneId.systemDefault())
                                .toLocalDateTime();
                    } else {
                        return Instant.ofEpochMilli((Long) fieldValue)
                                .atZone(ZoneId.systemDefault())
                                .toLocalDateTime();
                    }
                } else if (fieldValue instanceof String) {
                    return LocalDateTime.parse((String) fieldValue, DATETIME_FORMATTER);
                } else if (fieldValue instanceof Text) {
                    return LocalDateTime.parse(((Text) fieldValue).toString(), DATETIME_FORMATTER);
                } else {
                    return fieldValue;
                }
            default:
                return fieldValue;
        }
    }

    private Object convertArrowData(
            int rowIndex,
            Converter converter,
            FieldVector fieldVector,
            SeaTunnelDataType<?> seaTunnelDataType,
            Map<String, Function> genericsConverters) {
        if (converter == defaultConverter) {
            // no converter supports this vector type, keep the generic object read
            return defaultConverter.convert(rowIndex, fieldVector);
        }
        switch (seaTunnelDataType.getSqlType()) {
            case MAP:
            case ROW:
                return converter.convert(rowIndex, fieldVector, genericsConverters);
            case ARRAY:
                return convertArray(
                        rowIndex,
                        converter,
                        fieldVector,
                        (ArrayType) seaTunnelDataType,
                        genericsConverters);
            default:
                return converter.convert(rowIndex, fieldVector);
        }
    }

    /**
     * Returns the generic conversion plan of a column, building it on first use. The plan only
     * depends on the column type, so a complex column does not rebuild one map of functions for
     * every value it converts.
     *
     * @param fieldIndex index of the column in the SeaTunnel row type
     * @param seaTunnelDataType type of the column
     * @return the cached plan, or null when the column is not a map, array or row
     */
    private Map<String, Function> genericsConverters(
            int fieldIndex, SeaTunnelDataType<?> seaTunnelDataType) {
        switch (seaTunnelDataType.getSqlType()) {
            case MAP:
            case ARRAY:
            case ROW:
                break;
            default:
                return null;
        }
        Map<String, Function> cached = genericsConvertersCache.get(fieldIndex);
        if (cached == null) {
            // One plan instance is shared by every value of the column, so hand it out
            // read-only to enforce the Converter contract that implementations only read it.
            cached = Collections.unmodifiableMap(buildGenericsConverters(seaTunnelDataType));
            genericsConvertersCache.put(fieldIndex, cached);
        }
        return cached;
    }

    private Map<String, Function> buildGenericsConverters(SeaTunnelDataType<?> seaTunnelDataType) {
        Map<String, Function> fieldConverters = new HashMap<>();
        switch (seaTunnelDataType.getSqlType()) {
            case MAP:
                MapType mapType = (MapType) seaTunnelDataType;
                fieldConverters.put(Converter.MAP_KEY, genericsConvert(mapType.getKeyType()));
                fieldConverters.put(Converter.MAP_VALUE, genericsConvert(mapType.getValueType()));
                return fieldConverters;
            case ARRAY:
                ArrayType arrayType = (ArrayType) seaTunnelDataType;
                fieldConverters.put(
                        Converter.ARRAY_KEY, genericsConvert(arrayType.getElementType()));
                return fieldConverters;
            case ROW:
                SeaTunnelRowType rowType = (SeaTunnelRowType) seaTunnelDataType;
                String[] fieldNames = rowType.getFieldNames();
                List<SeaTunnelDataType<?>> fieldTypes = rowType.getChildren();
                for (int i = 0; i < fieldTypes.size(); i++) {
                    fieldConverters.put(fieldNames[i], genericsConvert(fieldTypes.get(i)));
                }
                return fieldConverters;
            default:
                throw new IllegalArgumentException(
                        String.format(
                                "Column type %s has no generic conversion plan",
                                seaTunnelDataType.getSqlType()));
        }
    }

    private Object convertArray(
            int rowIndex,
            Converter converter,
            FieldVector fieldVector,
            ArrayType arrayType,
            Map<String, Function> genericsConverters) {
        Object convertedValue = converter.convert(rowIndex, fieldVector, genericsConverters);
        if (convertedValue instanceof List) {
            List<?> list = (List<?>) convertedValue;
            Class<?> componentType = arrayType.getElementType().getTypeClass();
            Object array = Array.newInstance(componentType, list.size());
            for (int i = 0; i < list.size(); i++) {
                Array.set(array, i, list.get(i));
            }
            return array;
        }
        return convertedValue;
    }

    private Function<Object, Object> genericsConvert(SeaTunnelDataType dataType) {
        return value -> {
            if (dataType instanceof ArrayType) {
                if (value instanceof List) {
                    List<?> list = (List<?>) value;
                    Class<?> componentType = ((ArrayType) dataType).getElementType().getTypeClass();
                    Object array = Array.newInstance(componentType, list.size());
                    for (int i = 0; i < list.size(); i++) {
                        Array.set(array, i, list.get(i));
                    }
                    return array;
                }
            }
            return convertSeatunnelRowValue(dataType.getSqlType(), null, value);
        };
    }

    @Override
    public void close() {
        RuntimeException closeException = null;
        try {
            // ArrowStreamReader must be closed before RootAllocator.
            // ArrowStreamReader internally closes VectorSchemaRoot and releases all Arrow
            // buffer allocations back to the allocator. If the allocator is closed first,
            // it detects unreleased memory and throws IllegalStateException ("Memory was
            // leaked by query"), which is the root cause of issue #9863.
            if (arrowStreamReader != null) {
                arrowStreamReader.close();
            }
        } catch (IOException e) {
            closeException = new RuntimeException("failed to close arrow stream reader.", e);
        } catch (RuntimeException e) {
            // Arrow's ArrowReader.close() can also fail with unchecked exceptions (for example
            // from VectorSchemaRoot or dictionary vector cleanup). Route them through the same
            // aggregation as IOException; otherwise they would propagate directly and any
            // allocator close failure below would be dropped without a suppressed link, losing
            // the leak diagnostic this close path exists to preserve.
            closeException = e;
        } finally {
            try {
                if (rootAllocator != null) {
                    rootAllocator.close();
                }
            } catch (RuntimeException e) {
                if (closeException == null) {
                    closeException = e;
                } else {
                    closeException.addSuppressed(e);
                }
            }
        }
        if (closeException != null) {
            throw closeException;
        }
    }
}
