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
package org.apache.seatunnel.connectors.seatunnel.influxdbv2;

import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Maps one typed SeaTunnel row to a self-contained native line protocol point.
 *
 * <p>Column selections and native keys are resolved before the first write.
 */
final class InfluxV2Point {
    private static final int MAX_STRING_BYTES = 65536;
    private static final Set<String> RESERVED_KEYS = Set.of("time", "_field", "_measurement");
    private static final Set<SqlType> SCALARS =
            Set.of(
                    SqlType.STRING,
                    SqlType.BOOLEAN,
                    SqlType.TINYINT,
                    SqlType.SMALLINT,
                    SqlType.INT,
                    SqlType.BIGINT,
                    SqlType.FLOAT,
                    SqlType.DOUBLE,
                    SqlType.DECIMAL,
                    SqlType.NULL);
    private static final Set<SqlType> TIMESTAMPS =
            Set.of(
                    SqlType.TINYINT,
                    SqlType.SMALLINT,
                    SqlType.INT,
                    SqlType.BIGINT,
                    SqlType.DATE,
                    SqlType.TIMESTAMP,
                    SqlType.TIMESTAMP_TZ);

    private final InfluxV2Config config;
    private final int arity;
    private final Column measurement;
    private final Column timestamp;
    private final List<Column> tags;
    private final List<Column> fields;

    InfluxV2Point(InfluxV2Config config, SeaTunnelRowType type) {
        if (type == null) {
            throw InfluxV2Config.invalid("input row schema");
        }
        this.config = config;
        arity = type.getTotalFields();
        measurement =
                config.measurementField == null
                        ? null
                        : Column.resolve(
                                type,
                                config.measurementField,
                                Set.of(SqlType.STRING),
                                "measurement_field");
        timestamp =
                config.timeField == null
                        ? null
                        : Column.resolve(type, config.timeField, TIMESTAMPS, "time_field");
        Set<String> nativeKeys = new HashSet<>();
        tags = select(type, config.tags, nativeKeys, "tag_fields");
        tags.sort((left, right) -> Arrays.compareUnsigned(left.sortKey, right.sortKey));
        fields = select(type, config.fields, nativeKeys, "value_fields");
    }

    /**
     * Serializes one insert, including the timestamp that will be retained through request retries.
     *
     * <p>An omitted time field uses the caller's current UTC clock.
     */
    byte[] encode(SeaTunnelRow row, Instant now) throws InfluxV2Exception {
        if (row == null || row.getArity() != arity || row.getRowKind() != RowKind.INSERT) {
            throw new InfluxV2Exception("expected an INSERT row matching the input schema");
        }
        Object measurementValue = measurement == null ? config.measurement : measurement.read(row);
        if (!(measurementValue instanceof String)
                || !InfluxV2Config.validMeasurement((String) measurementValue)) {
            throw new InfluxV2Exception(
                    "measurement_field must contain a valid native measurement");
        }
        StringBuilder line = new StringBuilder();
        appendEscaped(line, (String) measurementValue, ", ");
        for (Column tag : tags) {
            Object value = tag.read(row);
            if (value == null || "".equals(value)) {
                continue;
            }
            if (!(value instanceof String)
                    && !(value instanceof Number)
                    && !(value instanceof Boolean)) {
                throw new InfluxV2Exception("tag_fields must contain scalar values");
            }
            String text = value.toString();
            checkString(text, "tag_fields");
            line.append(',').append(tag.escapedKey).append('=');
            appendEscaped(line, text, ",= ");
            checkLineSize(line);
        }
        boolean anyField = false;
        for (Column field : fields) {
            Object value = field.read(row);
            if (value == null) {
                continue;
            }
            line.append(anyField ? ',' : ' ').append(field.escapedKey).append('=');
            appendValue(line, value);
            checkLineSize(line);
            anyField = true;
        }
        if (!anyField) {
            throw new InfluxV2Exception("value_fields must contain at least one non-null value");
        }
        line.append(' ').append(time(row, now)).append('\n');
        byte[] bytes = line.toString().getBytes(StandardCharsets.UTF_8);
        if (bytes.length > config.batchBytes) {
            throw new InfluxV2Exception("point exceeds batch_bytes");
        }
        return bytes;
    }

    private void checkLineSize(StringBuilder line) throws InfluxV2Exception {
        if (line.length() > config.batchBytes) {
            throw new InfluxV2Exception("point exceeds batch_bytes");
        }
    }

    private String time(SeaTunnelRow row, Instant now) throws InfluxV2Exception {
        if (timestamp == null) {
            return config.precision.time(now);
        }
        Object value = timestamp.read(row);
        if (integer(value)) {
            return config.precision.time(BigInteger.valueOf(((Number) value).longValue()));
        }
        if (value instanceof OffsetDateTime) {
            return config.precision.time(((OffsetDateTime) value).toInstant());
        }
        if (value instanceof LocalDateTime) {
            return config.precision.time(((LocalDateTime) value).toInstant(ZoneOffset.UTC));
        }
        if (value instanceof LocalDate) {
            return config.precision.time(
                    ((LocalDate) value).atStartOfDay().toInstant(ZoneOffset.UTC));
        }
        if (value instanceof Instant) {
            return config.precision.time((Instant) value);
        }
        throw new InfluxV2Exception(
                "time_field is null or does not contain an integral epoch or timestamp");
    }

    private static boolean integer(Object value) {
        return value instanceof Byte
                || value instanceof Short
                || value instanceof Integer
                || value instanceof Long;
    }

    private static void appendValue(StringBuilder line, Object value) throws InfluxV2Exception {
        if (value instanceof String) {
            String text = (String) value;
            checkString(text, "value_fields");
            line.append('"');
            appendEscaped(line, text, "\"");
            line.append('"');
        } else if (value instanceof Boolean) {
            line.append(value);
        } else if (integer(value)) {
            line.append(value).append('i');
        } else if (value instanceof Float
                || value instanceof Double
                || value instanceof BigDecimal) {
            double asDouble = ((Number) value).doubleValue();
            if (!Double.isFinite(asDouble)
                    || value instanceof BigDecimal
                            && asDouble == 0.0
                            && ((BigDecimal) value).signum() != 0) {
                throw new InfluxV2Exception(
                        "value_fields contains a number outside the finite native float range");
            }
            line.append(value);
        } else {
            throw new InfluxV2Exception("value_fields contains an unsupported field type");
        }
    }

    private static void checkString(String value, String option) throws InfluxV2Exception {
        if (value.length() > MAX_STRING_BYTES
                || !InfluxV2Config.clean(value)
                || value.getBytes(StandardCharsets.UTF_8).length > MAX_STRING_BYTES) {
            throw new InfluxV2Exception(
                    option + " contains invalid text or exceeds the native string limit");
        }
    }

    private static void appendEscaped(StringBuilder target, String text, String delimiters) {
        for (int index = 0; index < text.length(); ++index) {
            char value = text.charAt(index);
            if (value == '\\' || delimiters.indexOf(value) >= 0) {
                target.append('\\');
            }
            target.append(value);
        }
    }

    private static List<Column> select(
            SeaTunnelRowType rowType, List<String> paths, Set<String> nativeKeys, String option) {
        List<Column> columns = new ArrayList<>(paths.size());
        for (String path : paths) {
            Column column = Column.resolve(rowType, path, SCALARS, option);
            if (column.name.isEmpty()
                    || column.name.startsWith("_")
                    || RESERVED_KEYS.contains(column.name)
                    || !InfluxV2Config.clean(column.name)
                    || !nativeKeys.add(column.name)) {
                throw InfluxV2Config.invalid(option + " native key");
            }
            columns.add(column);
        }
        return columns;
    }

    /**
     * Resolves a root field name or a JSON Pointer into nested SeaTunnel rows.
     *
     * <p>The terminal field name becomes the native tag or value key.
     */
    private static final class Column {
        private final int[] indexes;
        private final String name;
        private final String escapedKey;
        private final byte[] sortKey;

        private Column(int[] indexes, String name) {
            this.indexes = indexes;
            this.name = name;
            StringBuilder escaped = new StringBuilder(name.length());
            appendEscaped(escaped, name, ",= ");
            escapedKey = escaped.toString();
            sortKey = name.getBytes(StandardCharsets.UTF_8);
        }

        static Column resolve(
                SeaTunnelRowType rowType, String path, Set<SqlType> accepted, String option) {
            boolean pointer = path.startsWith("/");
            String[] parts = pointer ? path.substring(1).split("/", -1) : new String[] {path};
            int[] indexes = new int[parts.length];
            SeaTunnelDataType<?> type = rowType;
            String key = null;
            for (int depth = 0; depth < parts.length; ++depth) {
                if (!(type instanceof SeaTunnelRowType)) {
                    throw InfluxV2Config.invalid(option + " nested row path");
                }
                SeaTunnelRowType nested = (SeaTunnelRowType) type;
                key = pointer ? pointerPart(parts[depth], option) : parts[depth];
                int index = Arrays.asList(nested.getFieldNames()).indexOf(key);
                if (index < 0) {
                    throw InfluxV2Config.invalid(option + " input field");
                }
                indexes[depth] = index;
                type = nested.getFieldType(index);
            }
            if (!accepted.contains(type.getSqlType())) {
                throw InfluxV2Config.invalid(option + " field type");
            }
            return new Column(indexes, key);
        }

        private static String pointerPart(String part, String option) {
            for (int index = 0; index < part.length(); ++index) {
                if (part.charAt(index) == '~'
                        && (index + 1 >= part.length() || "01".indexOf(part.charAt(++index)) < 0)) {
                    throw InfluxV2Config.invalid(option + " JSON Pointer escape");
                }
            }
            return part.replace("~1", "/").replace("~0", "~");
        }

        Object read(SeaTunnelRow row) throws InfluxV2Exception {
            Object value = row;
            for (int index : indexes) {
                if (value == null) {
                    return null;
                }
                if (!(value instanceof SeaTunnelRow)
                        || index >= ((SeaTunnelRow) value).getArity()) {
                    throw new InfluxV2Exception(
                            "row does not match the configured nested field path");
                }
                value = ((SeaTunnelRow) value).getField(index);
            }
            return value;
        }
    }
}
