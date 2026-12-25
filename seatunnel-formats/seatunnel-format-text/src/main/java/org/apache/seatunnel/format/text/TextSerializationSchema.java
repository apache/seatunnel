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

package org.apache.seatunnel.format.text;

import org.apache.seatunnel.api.serialization.BytesEncoding;
import org.apache.seatunnel.api.serialization.SerializationSchema;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.common.utils.DateTimeUtils;
import org.apache.seatunnel.common.utils.DateUtils;
import org.apache.seatunnel.common.utils.TimeUtils;
import org.apache.seatunnel.format.text.constant.TextFormatConstant;
import org.apache.seatunnel.format.text.exception.SeaTunnelTextFormatException;

import lombok.NonNull;

import java.math.BigDecimal;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Map;
import java.util.stream.Collectors;

public class TextSerializationSchema implements SerializationSchema {
    private final SeaTunnelRowType seaTunnelRowType;
    private final String[] separators;
    private final DateUtils.Formatter dateFormatter;
    private final DateTimeUtils.Formatter dateTimeFormatter;
    private final TimeUtils.Formatter timeFormatter;
    private final Charset charset;
    private final String nullValue;
    /** When true, TIMESTAMP_TZ is serialized as wall-clock (no offset) for DB sinks like Doris. */
    private final boolean wallClockTimestampTz;

    /**
     * Zone used when {@link #wallClockTimestampTz} is true to drop the offset and emit a wall-clock
     * {@code LocalDateTime}. Defaults to {@link ZoneId#systemDefault()} for backward compatibility;
     * callers that know the target session zone (for example the Doris sink session timezone)
     * should pass it explicitly so the JVM default is not silently relied on.
     */
    private final ZoneId wallClockTimestampTzZoneId;

    private final BytesEncoding bytesEncoding;

    private TextSerializationSchema(
            @NonNull SeaTunnelRowType seaTunnelRowType,
            String[] separators,
            DateUtils.Formatter dateFormatter,
            DateTimeUtils.Formatter dateTimeFormatter,
            TimeUtils.Formatter timeFormatter,
            Charset charset,
            String nullValue,
            boolean wallClockTimestampTz,
            ZoneId wallClockTimestampTzZoneId,
            BytesEncoding bytesEncoding) {
        this.seaTunnelRowType = seaTunnelRowType;
        this.separators = separators;
        this.dateFormatter = dateFormatter;
        this.dateTimeFormatter = dateTimeFormatter;
        this.timeFormatter = timeFormatter;
        this.charset = charset;
        this.nullValue = nullValue;
        this.wallClockTimestampTz = wallClockTimestampTz;
        this.wallClockTimestampTzZoneId =
                wallClockTimestampTzZoneId == null
                        ? ZoneId.systemDefault()
                        : wallClockTimestampTzZoneId;
        this.bytesEncoding = bytesEncoding;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private SeaTunnelRowType seaTunnelRowType;
        private String[] separators = TextFormatConstant.SEPARATOR.clone();
        private DateUtils.Formatter dateFormatter = DateUtils.Formatter.YYYY_MM_DD;
        private DateTimeUtils.Formatter dateTimeFormatter =
                DateTimeUtils.Formatter.YYYY_MM_DD_HH_MM_SS;
        private TimeUtils.Formatter timeFormatter = TimeUtils.Formatter.HH_MM_SS;
        private Charset charset = StandardCharsets.UTF_8;
        private String nullValue = "";
        private boolean wallClockTimestampTz = false;
        private ZoneId wallClockTimestampTzZoneId = null;
        private BytesEncoding bytesEncoding = BytesEncoding.UTF8;

        private Builder() {}

        public Builder seaTunnelRowType(SeaTunnelRowType seaTunnelRowType) {
            this.seaTunnelRowType = seaTunnelRowType;
            return this;
        }

        public Builder delimiter(String delimiter) {
            this.separators[0] = delimiter;
            return this;
        }

        public Builder separators(String[] separators) {
            this.separators = separators;
            return this;
        }

        public Builder dateFormatter(DateUtils.Formatter dateFormatter) {
            this.dateFormatter = dateFormatter;
            return this;
        }

        public Builder dateTimeFormatter(DateTimeUtils.Formatter dateTimeFormatter) {
            this.dateTimeFormatter = dateTimeFormatter;
            return this;
        }

        public Builder timeFormatter(TimeUtils.Formatter timeFormatter) {
            this.timeFormatter = timeFormatter;
            return this;
        }

        public Builder charset(Charset charset) {
            this.charset = charset;
            return this;
        }

        public Builder nullValue(String nullValue) {
            this.nullValue = nullValue;
            return this;
        }

        /**
         * When set to true, TIMESTAMP_TZ fields are serialized as wall-clock local datetime
         * (dropping the timezone offset). Use this for DB sinks whose column type has no native
         * timezone support (e.g. Doris DATETIME).
         */
        public Builder wallClockTimestampTz(boolean wallClockTimestampTz) {
            this.wallClockTimestampTz = wallClockTimestampTz;
            return this;
        }

        /**
         * Sets the target zone used when {@link #wallClockTimestampTz(boolean)} is true. Pass the
         * actual session zone (for example the Doris sink session timezone) so the JVM default is
         * not silently relied on. If unset, {@link ZoneId#systemDefault()} is used.
         */
        public Builder wallClockTimestampTzZoneId(ZoneId wallClockTimestampTzZoneId) {
            this.wallClockTimestampTzZoneId = wallClockTimestampTzZoneId;
            return this;
        }

        /** Sets how BYTES values are represented. The other side must use the same encoding. */
        public Builder bytesEncoding(BytesEncoding bytesEncoding) {
            this.bytesEncoding = bytesEncoding;
            return this;
        }

        public TextSerializationSchema build() {
            return new TextSerializationSchema(
                    seaTunnelRowType,
                    separators,
                    dateFormatter,
                    dateTimeFormatter,
                    timeFormatter,
                    charset,
                    nullValue,
                    wallClockTimestampTz,
                    wallClockTimestampTzZoneId,
                    bytesEncoding);
        }
    }

    @Override
    public byte[] serialize(SeaTunnelRow element) {
        if (element.getFields().length != seaTunnelRowType.getTotalFields()) {
            throw new IndexOutOfBoundsException(
                    "The data does not match the configured schema information, please check");
        }
        Object[] fields = element.getFields();
        String[] strings = new String[fields.length];
        for (int i = 0; i < fields.length; i++) {
            strings[i] = convert(fields[i], seaTunnelRowType.getFieldType(i), 0);
        }
        return String.join(separators[0], strings).getBytes(charset);
    }

    private String convert(Object field, SeaTunnelDataType<?> fieldType, int level) {
        if (field == null) {
            return nullValue;
        }
        switch (fieldType.getSqlType()) {
            case DOUBLE:
            case FLOAT:
            case INT:
            case BOOLEAN:
            case TINYINT:
            case SMALLINT:
            case BIGINT:
                return field.toString();
            case DECIMAL:
                BigDecimal bd = (BigDecimal) field;
                return bd.stripTrailingZeros().toPlainString();
            case STRING:
                // The joined line is encoded once by serialize(), so a well-formed string needs
                // no per-field conversion here. An unpaired surrogate is different: the former
                // UTF-8 round trip normalized it to the charset replacement character before
                // the configured charset encoded the line, and skipping that normalization
                // changes the emitted bytes (for example FF FD instead of 00 3F for UTF-16BE).
                // Keep the normalization for the malformed case only.
                String text = field.toString();
                return hasUnpairedSurrogate(text)
                        ? new String(text.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8)
                        : text;
            case DATE:
                return DateUtils.toString((LocalDate) field, dateFormatter);
            case TIME:
                return TimeUtils.toString((LocalTime) field, timeFormatter);
            case TIMESTAMP:
                return DateTimeUtils.toString((LocalDateTime) field, dateTimeFormatter);
            case TIMESTAMP_TZ:
                OffsetDateTime odt = (OffsetDateTime) field;
                if (wallClockTimestampTz) {
                    // Preserve the instant and convert to the target zone (the Doris
                    // session zone when supplied, otherwise the JVM default for backward
                    // compatibility). A plain toLocalDateTime() would emit the wall-clock
                    // of the value's own offset (e.g. UTC), which shifts TIMESTAMP_TZ
                    // columns by the timezone delta once a sink such as Doris parses the
                    // wall-clock in its session timezone (issue #10795).
                    return DateTimeUtils.toString(
                            odt.atZoneSameInstant(wallClockTimestampTzZoneId).toLocalDateTime(),
                            dateTimeFormatter);
                }
                return odt.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
            case NULL:
                return "";
            case BYTES:
                return bytesEncoding.encode((byte[]) field);
            case ARRAY:
                SeaTunnelDataType<?> elementType = ((ArrayType<?, ?>) fieldType).getElementType();
                return Arrays.stream((Object[]) field)
                        .map(f -> convert(f, elementType, level + 1))
                        .collect(Collectors.joining(separators[level + 1]));
            case MAP:
                SeaTunnelDataType<?> keyType = ((MapType<?, ?>) fieldType).getKeyType();
                SeaTunnelDataType<?> valueType = ((MapType<?, ?>) fieldType).getValueType();
                return ((Map<Object, Object>) field)
                        .entrySet().stream()
                                .map(
                                        entry ->
                                                String.join(
                                                        separators[level + 2],
                                                        convert(entry.getKey(), keyType, level + 1),
                                                        convert(
                                                                entry.getValue(),
                                                                valueType,
                                                                level + 1)))
                                .collect(Collectors.joining(separators[level + 1]));
            case ROW:
                Object[] fields = ((SeaTunnelRow) field).getFields();
                String[] strings = new String[fields.length];
                for (int i = 0; i < fields.length; i++) {
                    strings[i] =
                            convert(
                                    fields[i],
                                    ((SeaTunnelRowType) fieldType).getFieldType(i),
                                    level + 1);
                }
                return String.join(separators[level + 1], strings);
            default:
                throw new SeaTunnelTextFormatException(
                        CommonErrorCodeDeprecated.UNSUPPORTED_DATA_TYPE,
                        String.format(
                                "SeaTunnel format text not supported for parsing this type [%s]",
                                fieldType.getSqlType()));
        }
    }

    /**
     * Reports whether a string contains an unpaired UTF-16 surrogate. Such a string is not valid
     * Unicode text, and the charset encoders replace the offending code unit, so the emitted bytes
     * depend on the conversion path taken before the line is encoded.
     */
    private static boolean hasUnpairedSurrogate(String text) {
        for (int i = 0; i < text.length(); i++) {
            char current = text.charAt(i);
            if (Character.isHighSurrogate(current)) {
                if (i + 1 >= text.length() || !Character.isLowSurrogate(text.charAt(i + 1))) {
                    return true;
                }
                i++;
            } else if (Character.isLowSurrogate(current)) {
                return true;
            }
        }
        return false;
    }
}
