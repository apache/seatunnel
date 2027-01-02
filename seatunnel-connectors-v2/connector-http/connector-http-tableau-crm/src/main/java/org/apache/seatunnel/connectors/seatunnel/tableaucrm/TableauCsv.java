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

package org.apache.seatunnel.connectors.seatunnel.tableaucrm;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.connectors.seatunnel.tableaucrm.TableauConfig.Operation;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.format.DateTimeFormatter;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Validates the Salesforce metadata and serializes exactly ordered CSV bytes.
 *
 * <p>Validation rejects data that would change through numeric rounding, truncation, or a
 * mismatched key before an upload can be staged in Salesforce.
 */
final class TableauCsv {
    private static final int MAX_COLUMNS = 5000;
    private static final int MAX_TEXT = 32000;
    private static final int MAX_RECORD = 400000;
    private static final Pattern NAME = Pattern.compile("[A-Za-z][A-Za-z0-9_]{0,254}");
    private static final BigInteger MIN_NUM = BigInteger.ONE.shiftLeft(55).negate();
    private static final BigInteger MAX_NUM = BigInteger.ONE.shiftLeft(55).subtract(BigInteger.ONE);

    private final List<Column> columns;
    private final Operation operation;
    final String metadata;
    final byte[] header;
    private final int identity;

    TableauCsv(SeaTunnelRowType schema, TableauConfig config) {
        operation = config.operation;
        if (schema.getTotalFields() == 0 || schema.getTotalFields() > MAX_COLUMNS) {
            throw TableauConfig.invalid(
                    TableauSinkOptions.METADATA, "unsupported input column count");
        }

        List<Column> declared = new ArrayList<>(schema.getTotalFields());
        validateNames(schema);
        if (config.metadata == null) {
            for (int i = 0; i < schema.getTotalFields(); i++) {
                declared.add(Column.text(schema.getFieldType(i).getSqlType(), MAX_TEXT));
            }
            columns = List.copyOf(declared);
            metadata = null;
            header = header(schema);
            identity = -1;
            return;
        }

        ObjectNode root = metadataObject(config.metadata);
        ObjectNode format = format(root);
        JsonNode fields = root.path("objects").path(0).path("fields");
        if (!root.path("objects").isArray()
                || root.path("objects").size() != 1
                || !fields.isArray()
                || fields.size() != schema.getTotalFields()) {
            throw TableauConfig.invalid(
                    TableauSinkOptions.METADATA,
                    "expected one object with exactly the ordered input fields");
        }
        int key = -1;
        int dateColumns = 0;
        boolean dimension = false;
        JsonNode object = root.path("objects").path(0);
        if (!text(object, "connector", 255)
                || !text(object, "fullyQualifiedName", 999)
                || !text(object, "label", 40)
                || !text(object, "name", 255)) {
            throw TableauConfig.invalid(
                    TableauSinkOptions.METADATA, "required object metadata is missing");
        }
        for (int i = 0; i < fields.size(); i++) {
            JsonNode field = fields.get(i);
            if (!schema.getFieldName(i).equals(field.path("name").textValue())
                    || !text(field, "fullyQualifiedName", 999)
                    || !text(field, "label", 255)) {
                throw TableauConfig.invalid(
                        TableauSinkOptions.METADATA,
                        "metadata field names or order do not match the input schema");
            }
            Column column = Column.parse(field, schema.getFieldType(i).getSqlType());
            declared.add(column);
            if (column.date != null && ++dateColumns > 1000) {
                throw TableauConfig.invalid(
                        TableauSinkOptions.METADATA, "more than 1000 date fields");
            }
            boolean skipped = flag(field, "isSkipped");
            boolean unique = flag(field, "isUniqueId");
            if (unique) {
                if (key >= 0
                        || !column.dimension
                        || skipped
                        || flag(field, "isMultiValue")
                        || column.type != SqlType.STRING) {
                    throw TableauConfig.invalid(
                            TableauSinkOptions.METADATA,
                            "one unskipped single-valued text column may be the unique ID");
                }
                key = i;
            }
            dimension |= column.dimension && !skipped;
        }
        if (operation == Operation.APPEND && key >= 0) {
            throw TableauConfig.invalid(
                    TableauSinkOptions.METADATA, "APPEND metadata must omit the unique ID");
        }
        if (!dimension
                || operation == Operation.UPSERT && key < 0
                || operation == Operation.DELETE && (key < 0 || fields.size() != 1)) {
            throw TableauConfig.invalid(
                    TableauSinkOptions.METADATA,
                    "a text dimension is required; upsert and delete require the native unique text key");
        }
        columns = List.copyOf(declared);
        identity = key;
        int headerLines = format.path("numberOfLinesToIgnore").asInt(0);
        header = headerLines == 1 ? header(schema) : new byte[0];
        format.put("numberOfLinesToIgnore", headerLines);
        format.remove("linesTerminatedBy");
        try {
            metadata = TableauHttp.serialize(root, "encode metadata");
        } catch (IOException invalid) {
            throw TableauConfig.invalid(
                    TableauSinkOptions.METADATA, "could not serialize upload metadata");
        }
    }

    private static byte[] header(SeaTunnelRowType schema) {
        return (String.join(",", schema.getFieldNames()) + "\r\n").getBytes(StandardCharsets.UTF_8);
    }

    private static void validateNames(SeaTunnelRowType schema) {
        Set<String> fields = new HashSet<>();
        for (String name : schema.getFieldNames()) {
            if (name == null || !NAME.matcher(name).matches()) {
                throw TableauConfig.invalid(
                        TableauSinkOptions.METADATA, "invalid input column name");
            }
            String plain = name.endsWith("__c") ? name.substring(0, name.length() - 3) : name;
            if (name.endsWith("_")
                    || plain.endsWith("_")
                    || plain.contains("__")
                    || !fields.add(name)) {
                throw TableauConfig.invalid(
                        TableauSinkOptions.METADATA, "invalid or duplicate input column name");
            }
        }
    }

    private static ObjectNode metadataObject(String metadata) {
        try {
            JsonNode parsed =
                    TableauHttp.decode(metadata.getBytes(StandardCharsets.UTF_8), "metadata");
            if (parsed.isObject()) {
                return (ObjectNode) parsed;
            }
        } catch (IOException invalid) {
            // The raw metadata may contain an access policy, so the error is fixed.
        }
        throw TableauConfig.invalid(
                TableauSinkOptions.METADATA, "expected a UTF-8 metadata object");
    }

    private static ObjectNode format(ObjectNode root) {
        JsonNode file = root.get("fileFormat");
        if (file == null) {
            return root.putObject("fileFormat");
        }
        if (!file.isObject()
                || !compatible(file, "charsetName", "UTF-8")
                || !compatible(file, "fieldsDelimitedBy", ",")
                || !compatible(file, "fieldsEnclosedBy", "\"")
                || !(compatible(file, "fieldsEscapedBy", "\"")
                        || compatible(file, "fieldsEscapedBy", ""))
                || !(compatible(file, "linesTerminatedBy", "\r\n")
                        || compatible(file, "linesTerminatedBy", "\n"))
                || file.has("numberOfLinesToIgnore")
                        && (!file.path("numberOfLinesToIgnore").isIntegralNumber()
                                || !file.path("numberOfLinesToIgnore").canConvertToInt()
                                || file.path("numberOfLinesToIgnore").intValue() < 0
                                || file.path("numberOfLinesToIgnore").intValue() > 1)) {
            throw TableauConfig.invalid(
                    TableauSinkOptions.METADATA,
                    "metadata must use standard UTF-8 comma CSV with zero or one header line");
        }
        return (ObjectNode) file;
    }

    private static boolean text(JsonNode value, String key, int maximum) {
        String field = value.path(key).textValue();
        return field != null && !field.isBlank() && field.length() <= maximum;
    }

    private static boolean compatible(JsonNode object, String name, String expected) {
        return !object.has(name) || expected.equals(object.path(name).textValue());
    }

    private static boolean flag(JsonNode field, String name) {
        if (field.has(name) && !field.path(name).isBoolean()) {
            throw TableauConfig.invalid(
                    TableauSinkOptions.METADATA, "invalid boolean metadata property");
        }
        return field.path(name).booleanValue();
    }

    /**
     * Writes one validated record, including Unicode, exact scalar conversions and escaped
     * controls.
     *
     * <p>A CSV empty string is quoted, while a null emits no bytes between its delimiters.
     */
    byte[] encode(SeaTunnelRow row) throws IOException {
        RowKind kind = row.getRowKind();
        if (row.getArity() != columns.size() || !validKind(kind)) {
            throw TableauHttp.failure(
                    "encode row", "row kind or columns do not match the configured operation");
        }
        StringBuilder csv = new StringBuilder();
        int characters = 0;
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                csv.append(',');
            }
            String text = columns.get(i).value(row.getField(i));
            if (i == identity && (text == null || text.isEmpty())) {
                throw TableauHttp.failure("encode row", "a unique ID value is missing");
            }
            if (text == null) {
                continue;
            }
            characters += text.length();
            if (characters > MAX_RECORD) {
                throw TableauHttp.failure(
                        "encode row", "record exceeds the provider character limit");
            }
            quote(csv, text);
        }
        return csv.append("\r\n").toString().getBytes(StandardCharsets.UTF_8);
    }

    private boolean validKind(RowKind kind) {
        if (kind == RowKind.INSERT) {
            return true;
        }
        return operation == Operation.DELETE && kind == RowKind.DELETE
                || operation == Operation.UPSERT && kind == RowKind.UPDATE_AFTER;
    }

    private static void quote(StringBuilder csv, String text) {
        boolean enclosed =
                text.isEmpty()
                        || text.chars()
                                .anyMatch(
                                        character ->
                                                character < 32
                                                        || character == ','
                                                        || character == '"'
                                                        || character == 127);
        if (!enclosed) {
            csv.append(text);
            return;
        }
        csv.append('"');
        for (int p = 0; p < text.length(); p++) {
            char character = text.charAt(p);
            if (character == '"') {
                csv.append('"');
            }
            csv.append(character);
        }
        csv.append('"');
    }

    /**
     * Maps one declared input scalar to its exact Salesforce CSV representation.
     *
     * <p>Text fields use explicit length checks. Numeric fields verify scale and fixed point
     * bounds.
     */
    private static final class Column {
        private final SqlType type;
        private final boolean dimension;
        private final int precision;
        private final int scale;
        private final DateTimeFormatter date;

        private Column(
                SqlType type, boolean dimension, int precision, int scale, DateTimeFormatter date) {
            this.type = type;
            this.dimension = dimension;
            this.precision = precision;
            this.scale = scale;
            this.date = date;
        }

        static Column text(SqlType type, int precision) {
            switch (type) {
                case STRING:
                case BOOLEAN:
                case TINYINT:
                case SMALLINT:
                case INT:
                case BIGINT:
                case FLOAT:
                case DOUBLE:
                case DECIMAL:
                case BYTES:
                case DATE:
                case TIME:
                case TIMESTAMP:
                case TIMESTAMP_TZ:
                case NULL:
                    return new Column(type, true, precision, -1, null);
                default:
                    throw TableauConfig.invalid(
                            TableauSinkOptions.METADATA,
                            "input must be a supported scalar; flatten complex fields upstream");
            }
        }

        static Column parse(JsonNode field, SqlType input) {
            String type = field.path("type").textValue();
            if ("Text".equals(type)) {
                return text(input, property(field, "precision", 1, MAX_TEXT, 255));
            }
            if ("Numeric".equals(type)) {
                int precision = property(field, "precision", 1, 18, -1);
                int scale = property(field, "scale", 0, Math.max(0, precision - 1), -1);
                if (!numeric(input)
                        || precision < 1
                        || scale < 0
                        || !compatible(field, "decimalSeparator", ".")
                        || !TableauCsv.text(field, "defaultValue", 128)) {
                    throw TableauConfig.invalid(
                            TableauSinkOptions.METADATA,
                            "numeric input requires precision, scale and a numeric default");
                }
                Column column = new Column(input, false, precision, scale, null);
                try {
                    column.number(field.path("defaultValue").textValue());
                } catch (IOException | IllegalArgumentException | ArithmeticException invalid) {
                    throw TableauConfig.invalid(
                            TableauSinkOptions.METADATA, "invalid numeric default");
                }
                return column;
            }
            if ("Date".equals(type)
                    && (input == SqlType.DATE
                            || input == SqlType.TIMESTAMP
                            || input == SqlType.TIMESTAMP_TZ)
                    && TableauCsv.text(field, "format", 96)) {
                try {
                    DateTimeFormatter format =
                            DateTimeFormatter.ofPattern(
                                    field.path("format").textValue(), Locale.ROOT);
                    return new Column(input, false, 128, -1, format);
                } catch (IllegalArgumentException invalid) {
                    throw TableauConfig.invalid(
                            TableauSinkOptions.METADATA, "invalid date field format");
                }
            }
            throw TableauConfig.invalid(
                    TableauSinkOptions.METADATA, "incompatible metadata field type");
        }

        private static boolean numeric(SqlType input) {
            switch (input) {
                case TINYINT:
                case SMALLINT:
                case INT:
                case BIGINT:
                case FLOAT:
                case DOUBLE:
                case DECIMAL:
                    return true;
                default:
                    return false;
            }
        }

        private static int property(JsonNode field, String key, int min, int max, int fallback) {
            JsonNode value = field.path(key);
            if (value.isMissingNode()) {
                return fallback;
            }
            if (!value.isIntegralNumber()
                    || !value.canConvertToInt()
                    || value.intValue() < min
                    || value.intValue() > max) {
                throw TableauConfig.invalid(
                        TableauSinkOptions.METADATA, "number or precision exceeds metadata limits");
            }
            return value.intValue();
        }

        private String number(String input) throws IOException {
            BigDecimal decimal = new BigDecimal(input);
            if (decimal.signum() != 0
                    && (decimal.precision() > 64 || Math.abs((long) decimal.scale()) > 64L)) {
                throw TableauHttp.failure(
                        "encode row", "numeric value exceeds the native precision");
            }
            BigDecimal number = decimal.setScale(scale, RoundingMode.UNNECESSARY);
            BigInteger fixed = number.unscaledValue();
            if (number.precision() > precision
                    || fixed.compareTo(MIN_NUM) < 0
                    || fixed.compareTo(MAX_NUM) > 0) {
                throw TableauHttp.failure(
                        "encode row", "numeric value exceeds the native precision");
            }
            return number.toPlainString();
        }

        private String value(Object input) throws IOException {
            if (input == null) {
                return null;
            }
            try {
                String rendered;
                if (scale >= 0) {
                    return number(input.toString());
                } else if (date != null) {
                    rendered = date.format((TemporalAccessor) input);
                } else if (type == SqlType.BYTES) {
                    byte[] bytes = (byte[]) input;
                    if (bytes.length > MAX_TEXT * 3 / 4) {
                        throw TableauHttp.failure(
                                "encode row", "binary value exceeds its text precision");
                    }
                    rendered = Base64.getEncoder().encodeToString(bytes);
                } else if (input instanceof BigDecimal) {
                    BigDecimal value = (BigDecimal) input;
                    if (Math.abs((long) value.scale()) > MAX_TEXT || value.precision() > MAX_TEXT) {
                        throw TableauHttp.failure(
                                "encode row", "decimal string exceeds its text precision");
                    }
                    rendered = value.toPlainString();
                } else {
                    rendered = input.toString();
                }
                if (rendered.length() > precision
                        || !StandardCharsets.UTF_8.newEncoder().canEncode(rendered)) {
                    throw TableauHttp.failure(
                            "encode row", "text exceeds precision or contains invalid Unicode");
                }
                return rendered;
            } catch (IllegalArgumentException
                    | ArithmeticException
                    | DateTimeException
                    | ClassCastException invalid) {
                throw TableauHttp.failure(
                        "encode row", "value does not match the declared metadata");
            }
        }
    }
}
