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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.mysql;

import org.apache.seatunnel.shade.com.google.common.base.Preconditions;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.converter.BasicTypeDefine;
import org.apache.seatunnel.api.table.converter.TypeConverter;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.connectors.seatunnel.common.source.TypeDefineUtils;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcCommonOptions;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.DatabaseIdentifier;

import com.google.auto.service.AutoService;
import com.mysql.cj.MysqlType;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

// reference https://dev.mysql.com/doc/refman/8.0/en/data-types.html
@Slf4j
@AutoService(TypeConverter.class)
public class MySqlTypeConverter implements TypeConverter<BasicTypeDefine<MysqlType>> {

    // ============================data types=====================
    public static final String MYSQL_NULL = "NULL";
    public static final String MYSQL_BIT = "BIT";
    public static final String MYSQL_BIT_UNSIGNED = "BIT UNSIGNED";

    // -------------------------number----------------------------
    public static final String MYSQL_TINYINT = "TINYINT";
    public static final String MYSQL_TINYINT_UNSIGNED = "TINYINT UNSIGNED";
    public static final String MYSQL_SMALLINT = "SMALLINT";
    public static final String MYSQL_SMALLINT_UNSIGNED = "SMALLINT UNSIGNED";
    public static final String MYSQL_MEDIUMINT = "MEDIUMINT";
    public static final String MYSQL_MEDIUMINT_UNSIGNED = "MEDIUMINT UNSIGNED";
    public static final String MYSQL_INT = "INT";
    public static final String MYSQL_INT_UNSIGNED = "INT UNSIGNED";
    public static final String MYSQL_INTEGER = "INTEGER";
    public static final String MYSQL_INTEGER_UNSIGNED = "INTEGER UNSIGNED";
    public static final String MYSQL_BIGINT = "BIGINT";
    public static final String MYSQL_BIGINT_UNSIGNED = "BIGINT UNSIGNED";
    public static final String MYSQL_DECIMAL = "DECIMAL";
    public static final String MYSQL_DECIMAL_UNSIGNED = "DECIMAL UNSIGNED";
    public static final String MYSQL_FLOAT = "FLOAT";
    public static final String MYSQL_FLOAT_UNSIGNED = "FLOAT UNSIGNED";
    public static final String MYSQL_DOUBLE = "DOUBLE";
    public static final String MYSQL_DOUBLE_UNSIGNED = "DOUBLE UNSIGNED";

    // -------------------------string----------------------------
    public static final String MYSQL_CHAR = "CHAR";
    public static final String MYSQL_VARCHAR = "VARCHAR";
    public static final String MYSQL_TINYTEXT = "TINYTEXT";
    public static final String MYSQL_MEDIUMTEXT = "MEDIUMTEXT";
    public static final String MYSQL_TEXT = "TEXT";
    public static final String MYSQL_LONGTEXT = "LONGTEXT";
    public static final String MYSQL_JSON = "JSON";
    public static final String MYSQL_ENUM = "ENUM";
    public static final String MYSQL_SET = "SET";
    // Not a real MySQL type. It is synthesized by convert() when the catalog marks a SET column as
    // unsigned, which happens because unsigned detection is a substring match over the whole
    // COLUMN_TYPE, e.g. SET('REAL_AS_FLOAT','NO_UNSIGNED_SUBTRACTION',...). Columns reported this
    // way are handled exactly like SET. See https://github.com/apache/seatunnel/issues/10451
    public static final String MYSQL_SET_UNSIGNED = "SET UNSIGNED";

    // ------------------------------time-------------------------
    public static final String MYSQL_DATE = "DATE";
    public static final String MYSQL_DATETIME = "DATETIME";
    public static final String MYSQL_TIME = "TIME";
    public static final String MYSQL_TIMESTAMP = "TIMESTAMP";
    public static final String MYSQL_YEAR = "YEAR";
    public static final String MYSQL_YEAR_UNSIGNED = "YEAR UNSIGNED";

    // ------------------------------blob-------------------------
    public static final String MYSQL_TINYBLOB = "TINYBLOB";
    public static final String MYSQL_MEDIUMBLOB = "MEDIUMBLOB";
    public static final String MYSQL_BLOB = "BLOB";
    public static final String MYSQL_LONGBLOB = "LONGBLOB";
    public static final String MYSQL_BINARY = "BINARY";
    public static final String MYSQL_VARBINARY = "VARBINARY";
    public static final String MYSQL_GEOMETRY = "GEOMETRY";
    /**
     * MySQL 9.0 VECTOR stores little-endian four-byte floating entries. The connector exposes the
     * stored bytes without introducing a separate floating-vector row type.
     */
    public static final String MYSQL_VECTOR = "VECTOR";
    /**
     * Default number of floating entries when a VECTOR column declares no dimension. Catalog byte
     * widths multiply this dimension by the four bytes stored for each entry.
     */
    public static final long MYSQL_VECTOR_DEFAULT_DIMENSION = 2048L;

    /**
     * Suffix that turns the name of a numeric type into the name of its {@code UNSIGNED} variant,
     * e.g. {@code INT} into {@code INT UNSIGNED}.
     */
    private static final String UNSIGNED_SUFFIX = " UNSIGNED";

    /**
     * Base names of the numeric types that accept the {@code UNSIGNED} attribute. The members are
     * computed from the {@code *_UNSIGNED} type names listed below by stripping {@link
     * #UNSIGNED_SUFFIX}, so the set itself is never re-typed by hand and cannot disagree with those
     * names about spelling or case. Adding a numeric type still means declaring its {@code
     * *_UNSIGNED} constant and listing it below; {@code MySqlTypeConverterTest} reflects over the
     * constants and fails when the two fall out of step, so the entry cannot be forgotten silently.
     *
     * <p>The membership follows those constants and not MySQL's own rules, which is why {@code BIT}
     * and {@code YEAR} are members. They are declared for parity with the MySQL type list even
     * though MySQL does not accept {@code UNSIGNED} on them, and {@code
     * OceanBaseMySqlTypeConverter} has no {@code *_UNSIGNED} case for either. Keeping the superset
     * is the safe choice: the guard only answers "is this column unsigned", and narrowing it per
     * dialect would silently drop the attribute for the shared numeric types.
     *
     * <p>{@code MYSQL_SET_UNSIGNED} is deliberately not a member. That key is synthesized when a
     * non-numeric {@code SET} column is mis-flagged as unsigned, and the guard exists to stop that
     * mis-flagging, so accepting it here would undo the fix.
     */
    private static final Set<String> UNSIGNED_BASE_TYPE_NAMES =
            Collections.unmodifiableSet(
                    Stream.of(
                                    MYSQL_BIT_UNSIGNED,
                                    MYSQL_TINYINT_UNSIGNED,
                                    MYSQL_SMALLINT_UNSIGNED,
                                    MYSQL_MEDIUMINT_UNSIGNED,
                                    MYSQL_INT_UNSIGNED,
                                    MYSQL_INTEGER_UNSIGNED,
                                    MYSQL_BIGINT_UNSIGNED,
                                    MYSQL_DECIMAL_UNSIGNED,
                                    MYSQL_FLOAT_UNSIGNED,
                                    MYSQL_DOUBLE_UNSIGNED,
                                    MYSQL_YEAR_UNSIGNED)
                            .map(
                                    name ->
                                            name.substring(
                                                    0, name.length() - UNSIGNED_SUFFIX.length()))
                            .collect(Collectors.toSet()));

    public static final int DEFAULT_PRECISION = 38;
    public static final int MAX_PRECISION = 65;
    public static final int DEFAULT_SCALE = 18;
    public static final int MAX_SCALE = 30;
    public static final int MAX_TIME_SCALE = 6;
    public static final int MAX_TIMESTAMP_SCALE = 6;
    public static final long POWER_2_8 = (long) Math.pow(2, 8);
    public static final long POWER_2_16 = (long) Math.pow(2, 16);
    public static final long POWER_2_24 = (long) Math.pow(2, 24);
    public static final long POWER_2_32 = (long) Math.pow(2, 32);
    public static final long MAX_VARBINARY_LENGTH = POWER_2_16 - 4;
    public static final MySqlTypeConverter DEFAULT_INSTANCE =
            new MySqlTypeConverter(MySqlVersion.V_5_7);

    private final MySqlVersion version;
    private final boolean intTypeNarrowing;

    public MySqlTypeConverter() {
        this(MySqlVersion.V_5_7, JdbcCommonOptions.INT_TYPE_NARROWING.defaultValue());
    }

    public MySqlTypeConverter(MySqlVersion version) {
        this(version, JdbcCommonOptions.INT_TYPE_NARROWING.defaultValue());
    }

    public MySqlTypeConverter(MySqlVersion version, boolean intTypeNarrowing) {
        this.version = version;
        this.intTypeNarrowing = intTypeNarrowing;
    }

    @Override
    public String identifier() {
        return DatabaseIdentifier.MYSQL;
    }

    @Override
    public Column convert(BasicTypeDefine typeDefine) {
        PhysicalColumn.PhysicalColumnBuilder builder =
                PhysicalColumn.builder()
                        .name(typeDefine.getName())
                        .sourceType(typeDefine.getColumnType())
                        .nullable(typeDefine.isNullable())
                        .defaultValue(typeDefine.getDefaultValue())
                        .comment(typeDefine.getComment());

        String mysqlDataType = typeDefine.getDataType().toUpperCase(Locale.ROOT);
        if (mysqlDataType.endsWith("ZEROFILL")) {
            mysqlDataType =
                    mysqlDataType.substring(0, mysqlDataType.length() - "ZEROFILL".length()).trim();
        }
        if (typeDefine.isUnsigned() && !(mysqlDataType.endsWith(UNSIGNED_SUFFIX))) {
            mysqlDataType = mysqlDataType + UNSIGNED_SUFFIX;
        }
        switch (mysqlDataType) {
            case MYSQL_NULL:
                builder.dataType(BasicType.VOID_TYPE);
                break;
            case MYSQL_BIT:
            case MYSQL_BIT_UNSIGNED:
                if ((typeDefine.getLength() == null || typeDefine.getLength() <= 0)
                        && intTypeNarrowing) {
                    builder.dataType(BasicType.BOOLEAN_TYPE);
                } else if ((typeDefine.getLength() == 1) && intTypeNarrowing) {
                    builder.dataType(BasicType.BOOLEAN_TYPE);
                } else {
                    builder.dataType(PrimitiveByteArrayType.INSTANCE);
                    // BIT(M) -> BYTE(M/8)
                    long byteLength = typeDefine.getLength() / 8;
                    byteLength += typeDefine.getLength() % 8 > 0 ? 1 : 0;
                    builder.columnLength(byteLength);
                }
                break;
            case MYSQL_TINYINT:
                if (typeDefine.getColumnType().equalsIgnoreCase("tinyint(1)") && intTypeNarrowing) {
                    builder.dataType(BasicType.BOOLEAN_TYPE);
                } else {
                    builder.dataType(BasicType.BYTE_TYPE);
                }
                break;
            case MYSQL_TINYINT_UNSIGNED:
            case MYSQL_SMALLINT:
                builder.dataType(BasicType.SHORT_TYPE);
                break;
            case MYSQL_SMALLINT_UNSIGNED:
            case MYSQL_MEDIUMINT:
            case MYSQL_MEDIUMINT_UNSIGNED:
            case MYSQL_INT:
            case MYSQL_INTEGER:
            case MYSQL_YEAR:
            case MYSQL_YEAR_UNSIGNED:
                builder.dataType(BasicType.INT_TYPE);
                break;
            case MYSQL_INT_UNSIGNED:
            case MYSQL_INTEGER_UNSIGNED:
            case MYSQL_BIGINT:
                builder.dataType(BasicType.LONG_TYPE);
                break;
            case MYSQL_BIGINT_UNSIGNED:
                DecimalType intDecimalType = new DecimalType(20, 0);
                builder.dataType(intDecimalType);
                builder.columnLength(Long.valueOf(intDecimalType.getPrecision()));
                builder.scale(intDecimalType.getScale());
                break;
            case MYSQL_FLOAT:
                builder.dataType(BasicType.FLOAT_TYPE);
                break;
            case MYSQL_FLOAT_UNSIGNED:
                log.warn("{} will probably cause value overflow.", MYSQL_FLOAT_UNSIGNED);
                builder.dataType(BasicType.FLOAT_TYPE);
                break;
            case MYSQL_DOUBLE:
                builder.dataType(BasicType.DOUBLE_TYPE);
                break;
            case MYSQL_DOUBLE_UNSIGNED:
                log.warn("{} will probably cause value overflow.", MYSQL_DOUBLE_UNSIGNED);
                builder.dataType(BasicType.DOUBLE_TYPE);
                break;
            case MYSQL_DECIMAL:
                Preconditions.checkArgument(typeDefine.getPrecision() > 0);

                DecimalType decimalType;
                if (typeDefine.getPrecision() > DEFAULT_PRECISION) {
                    log.warn("{} will probably cause value overflow.", MYSQL_DECIMAL);
                    decimalType = new DecimalType(DEFAULT_PRECISION, DEFAULT_SCALE);
                } else {
                    decimalType =
                            new DecimalType(
                                    typeDefine.getPrecision().intValue(),
                                    typeDefine.getScale() == null
                                            ? 0
                                            : typeDefine.getScale().intValue());
                }
                builder.dataType(decimalType);
                builder.columnLength(Long.valueOf(decimalType.getPrecision()));
                builder.scale(decimalType.getScale());
                break;
            case MYSQL_DECIMAL_UNSIGNED:
                Preconditions.checkArgument(typeDefine.getPrecision() > 0);

                log.warn("{} will probably cause value overflow.", MYSQL_DECIMAL_UNSIGNED);
                DecimalType decimalUnsignedType =
                        new DecimalType(
                                typeDefine.getPrecision().intValue() + 1,
                                typeDefine.getScale() == null
                                        ? 0
                                        : typeDefine.getScale().intValue());
                builder.dataType(decimalUnsignedType);
                builder.columnLength(Long.valueOf(decimalUnsignedType.getPrecision()));
                builder.scale(decimalUnsignedType.getScale());
                break;
            case MYSQL_ENUM:
            case MYSQL_SET:
            case MYSQL_SET_UNSIGNED:
                if (MYSQL_SET_UNSIGNED.equals(mysqlDataType)) {
                    log.warn(
                            "Column {} with type {} was reported as {}; not a real MySQL type, converting as {}.",
                            typeDefine.getName(),
                            typeDefine.getColumnType(),
                            MYSQL_SET_UNSIGNED,
                            MYSQL_SET);
                }
                builder.dataType(BasicType.STRING_TYPE);
                if (typeDefine.getLength() == null || typeDefine.getLength() <= 0) {
                    builder.columnLength(100L);
                } else {
                    builder.columnLength(typeDefine.getLength());
                }
                break;
            case MYSQL_CHAR:
            case MYSQL_VARCHAR:
                if (typeDefine.getLength() == null || typeDefine.getLength() <= 0) {
                    builder.columnLength(TypeDefineUtils.charTo4ByteLength(1L));
                } else {
                    builder.columnLength(typeDefine.getLength());
                }
                builder.dataType(BasicType.STRING_TYPE);
                break;
            case MYSQL_TINYTEXT:
                builder.dataType(BasicType.STRING_TYPE);
                builder.columnLength(POWER_2_8 - 1);
                break;
            case MYSQL_TEXT:
                builder.dataType(BasicType.STRING_TYPE);
                builder.columnLength(POWER_2_16 - 1);
                break;
            case MYSQL_MEDIUMTEXT:
                builder.dataType(BasicType.STRING_TYPE);
                builder.columnLength(POWER_2_24 - 1);
                break;
            case MYSQL_LONGTEXT:
                builder.dataType(BasicType.STRING_TYPE);
                builder.columnLength(POWER_2_32 - 1);
                break;
            case MYSQL_JSON:
                builder.dataType(BasicType.STRING_TYPE);
                break;
            case MYSQL_BINARY:
            case MYSQL_VARBINARY:
                if (typeDefine.getLength() == null || typeDefine.getLength() <= 0) {
                    builder.columnLength(1L);
                } else {
                    builder.columnLength(typeDefine.getLength());
                }
                builder.dataType(PrimitiveByteArrayType.INSTANCE);
                break;
            case MYSQL_VECTOR:
                // MySQL-compatible servers also expose VECTOR, with different wire formats.
                // Only a MySQL 9 catalog or the MySQL CDC VECTOR parser selects this version.
                if (version != MySqlVersion.V_9_0) {
                    throw CommonError.convertToSeaTunnelTypeError(
                            DatabaseIdentifier.MYSQL, mysqlDataType, typeDefine.getName());
                }
                if (typeDefine.getLength() == null || typeDefine.getLength() <= 0) {
                    builder.columnLength(MYSQL_VECTOR_DEFAULT_DIMENSION * Float.BYTES);
                } else {
                    builder.columnLength(typeDefine.getLength());
                }
                builder.dataType(PrimitiveByteArrayType.INSTANCE);
                break;
            case MYSQL_TINYBLOB:
                builder.dataType(PrimitiveByteArrayType.INSTANCE);
                builder.columnLength(POWER_2_8 - 1);
                break;
            case MYSQL_BLOB:
                builder.dataType(PrimitiveByteArrayType.INSTANCE);
                builder.columnLength(POWER_2_16 - 1);
                break;
            case MYSQL_MEDIUMBLOB:
                builder.dataType(PrimitiveByteArrayType.INSTANCE);
                builder.columnLength(POWER_2_24 - 1);
                break;
            case MYSQL_LONGBLOB:
                builder.dataType(PrimitiveByteArrayType.INSTANCE);
                builder.columnLength(POWER_2_32 - 1);
                break;
            case MYSQL_GEOMETRY:
                builder.dataType(PrimitiveByteArrayType.INSTANCE);
                break;
            case MYSQL_DATE:
                builder.dataType(LocalTimeType.LOCAL_DATE_TYPE);
                break;
            case MYSQL_TIME:
                builder.dataType(LocalTimeType.LOCAL_TIME_TYPE);
                builder.scale(typeDefine.getScale());
                break;
            case MYSQL_DATETIME:
                builder.dataType(LocalTimeType.LOCAL_DATE_TIME_TYPE);
                builder.scale(typeDefine.getScale());
                break;
            case MYSQL_TIMESTAMP:
                // MySQL TIMESTAMP is LTZ (stored as UTC, displayed in session timezone)
                builder.dataType(LocalTimeType.OFFSET_DATE_TIME_TYPE);
                builder.scale(typeDefine.getScale());
                break;
            default:
                throw CommonError.convertToSeaTunnelTypeError(
                        DatabaseIdentifier.MYSQL, mysqlDataType, typeDefine.getName());
        }
        return builder.build();
    }

    @Override
    public BasicTypeDefine<MysqlType> reconvert(Column column) {
        BasicTypeDefine.BasicTypeDefineBuilder builder =
                BasicTypeDefine.<MysqlType>builder()
                        .name(column.getName())
                        .nullable(column.isNullable())
                        .comment(column.getComment())
                        .defaultValue(column.getDefaultValue());
        switch (column.getDataType().getSqlType()) {
            case NULL:
                builder.nativeType(MysqlType.NULL);
                builder.columnType(MYSQL_NULL);
                builder.dataType(MYSQL_NULL);
                break;
            case BOOLEAN:
                builder.nativeType(MysqlType.BOOLEAN);
                builder.columnType(String.format("%s(%s)", MYSQL_TINYINT, 1));
                builder.dataType(MYSQL_TINYINT);
                builder.length(1L);
                break;
            case TINYINT:
                builder.nativeType(MysqlType.TINYINT);
                builder.columnType(MYSQL_TINYINT);
                builder.dataType(MYSQL_TINYINT);
                break;
            case SMALLINT:
                builder.nativeType(MysqlType.SMALLINT);
                builder.columnType(MYSQL_SMALLINT);
                builder.dataType(MYSQL_SMALLINT);
                break;
            case INT:
                builder.nativeType(MysqlType.INT);
                builder.columnType(MYSQL_INT);
                builder.dataType(MYSQL_INT);
                break;
            case BIGINT:
                builder.nativeType(MysqlType.BIGINT);
                builder.columnType(MYSQL_BIGINT);
                builder.dataType(MYSQL_BIGINT);
                break;
            case FLOAT:
                builder.nativeType(MysqlType.FLOAT);
                builder.columnType(MYSQL_FLOAT);
                builder.dataType(MYSQL_FLOAT);
                break;
            case DOUBLE:
                builder.nativeType(MysqlType.DOUBLE);
                builder.columnType(MYSQL_DOUBLE);
                builder.dataType(MYSQL_DOUBLE);
                break;
            case DECIMAL:
                DecimalType decimalType = (DecimalType) column.getDataType();
                long precision = decimalType.getPrecision();
                int scale = decimalType.getScale();
                if (precision <= 0) {
                    precision = DEFAULT_PRECISION;
                    scale = DEFAULT_SCALE;
                    log.warn(
                            "The decimal column {} type decimal({},{}) is out of range, "
                                    + "which is precision less than 0, "
                                    + "it will be converted to decimal({},{})",
                            column.getName(),
                            decimalType.getPrecision(),
                            decimalType.getScale(),
                            precision,
                            scale);
                } else if (precision > MAX_PRECISION) {
                    scale = (int) Math.max(0, scale - (precision - MAX_PRECISION));
                    precision = MAX_PRECISION;
                    log.warn(
                            "The decimal column {} type decimal({},{}) is out of range, "
                                    + "which exceeds the maximum precision of {}, "
                                    + "it will be converted to decimal({},{})",
                            column.getName(),
                            decimalType.getPrecision(),
                            decimalType.getScale(),
                            MAX_PRECISION,
                            precision,
                            scale);
                }
                if (scale < 0) {
                    scale = 0;
                    log.warn(
                            "The decimal column {} type decimal({},{}) is out of range, "
                                    + "which is scale less than 0, "
                                    + "it will be converted to decimal({},{})",
                            column.getName(),
                            decimalType.getPrecision(),
                            decimalType.getScale(),
                            precision,
                            scale);
                } else if (scale > MAX_SCALE) {
                    scale = MAX_SCALE;
                    log.warn(
                            "The decimal column {} type decimal({},{}) is out of range, "
                                    + "which exceeds the maximum scale of {}, "
                                    + "it will be converted to decimal({},{})",
                            column.getName(),
                            decimalType.getPrecision(),
                            decimalType.getScale(),
                            MAX_SCALE,
                            precision,
                            scale);
                }

                builder.nativeType(MysqlType.DECIMAL);
                builder.columnType(String.format("%s(%s,%s)", MYSQL_DECIMAL, precision, scale));
                builder.dataType(MYSQL_DECIMAL);
                builder.precision(precision);
                builder.scale(scale);
                break;
            case BYTES:
                if (column.getColumnLength() == null || column.getColumnLength() <= 0) {
                    builder.nativeType(MysqlType.VARBINARY);
                    builder.columnType(
                            String.format("%s(%s)", MYSQL_VARBINARY, MAX_VARBINARY_LENGTH / 2));
                    builder.dataType(MYSQL_VARBINARY);
                } else if (column.getColumnLength() < MAX_VARBINARY_LENGTH) {
                    builder.nativeType(MysqlType.VARBINARY);
                    builder.columnType(
                            String.format("%s(%s)", MYSQL_VARBINARY, column.getColumnLength()));
                    builder.dataType(MYSQL_VARBINARY);
                } else if (column.getColumnLength() < POWER_2_24) {
                    builder.nativeType(MysqlType.MEDIUMBLOB);
                    builder.columnType(MYSQL_MEDIUMBLOB);
                    builder.dataType(MYSQL_MEDIUMBLOB);
                } else {
                    builder.nativeType(MysqlType.LONGBLOB);
                    builder.columnType(MYSQL_LONGBLOB);
                    builder.dataType(MYSQL_LONGBLOB);
                }
                break;
            case STRING:
                if (column.getColumnLength() == null || column.getColumnLength() <= 0) {
                    builder.nativeType(MysqlType.LONGTEXT);
                    builder.columnType(MYSQL_LONGTEXT);
                    builder.dataType(MYSQL_LONGTEXT);
                } else if (column.getColumnLength() < POWER_2_8) {
                    builder.nativeType(MysqlType.VARCHAR);
                    builder.columnType(
                            String.format("%s(%s)", MYSQL_VARCHAR, column.getColumnLength()));
                    builder.dataType(MYSQL_VARCHAR);
                } else if (column.getColumnLength() < POWER_2_16) {
                    builder.nativeType(MysqlType.TEXT);
                    builder.columnType(MYSQL_TEXT);
                    builder.dataType(MYSQL_TEXT);
                } else if (column.getColumnLength() < POWER_2_24) {
                    builder.nativeType(MysqlType.MEDIUMTEXT);
                    builder.columnType(MYSQL_MEDIUMTEXT);
                    builder.dataType(MYSQL_MEDIUMTEXT);
                } else {
                    builder.nativeType(MysqlType.LONGTEXT);
                    builder.columnType(MYSQL_LONGTEXT);
                    builder.dataType(MYSQL_LONGTEXT);
                }
                break;
            case DATE:
                builder.nativeType(MysqlType.DATE);
                builder.columnType(MYSQL_DATE);
                builder.dataType(MYSQL_DATE);
                break;
            case TIME:
                builder.nativeType(MysqlType.TIME);
                builder.dataType(MYSQL_TIME);
                if (version.isAtOrBefore(MySqlVersion.V_5_5)) {
                    builder.columnType(MYSQL_TIME);
                } else if (column.getScale() != null && column.getScale() > 0) {
                    int timeScale = column.getScale();
                    if (timeScale > MAX_TIME_SCALE) {
                        timeScale = MAX_TIME_SCALE;
                        log.warn(
                                "The time column {} type time({}) is out of range, "
                                        + "which exceeds the maximum scale of {}, "
                                        + "it will be converted to time({})",
                                column.getName(),
                                column.getScale(),
                                MAX_SCALE,
                                timeScale);
                    }
                    builder.columnType(String.format("%s(%s)", MYSQL_TIME, timeScale));
                    builder.scale(timeScale);
                } else {
                    builder.columnType(MYSQL_TIME);
                }
                break;
            case TIMESTAMP:
                builder.nativeType(MysqlType.DATETIME);
                builder.dataType(MYSQL_DATETIME);
                if (version.isAtOrBefore(MySqlVersion.V_5_5)) {
                    builder.columnType(MYSQL_DATETIME);
                } else if (column.getScale() != null && column.getScale() > 0) {
                    int timestampScale = column.getScale();
                    if (timestampScale > MAX_TIMESTAMP_SCALE) {
                        timestampScale = MAX_TIMESTAMP_SCALE;
                        log.warn(
                                "The timestamp column {} type timestamp({}) is out of range, "
                                        + "which exceeds the maximum scale of {}, "
                                        + "it will be converted to timestamp({})",
                                column.getName(),
                                column.getScale(),
                                MAX_TIMESTAMP_SCALE,
                                timestampScale);
                    }
                    builder.columnType(String.format("%s(%s)", MYSQL_DATETIME, timestampScale));
                    builder.scale(timestampScale);
                } else {
                    builder.columnType(MYSQL_DATETIME);
                }
                break;
            case TIMESTAMP_TZ:
                // TIMESTAMP_TZ (LTZ) maps back to MySQL TIMESTAMP
                builder.nativeType(MysqlType.TIMESTAMP);
                builder.dataType(MYSQL_TIMESTAMP);
                if (version.isAtOrBefore(MySqlVersion.V_5_5)) {
                    builder.columnType(MYSQL_TIMESTAMP);
                } else if (column.getScale() != null && column.getScale() > 0) {
                    int timestampTzScale = column.getScale();
                    if (timestampTzScale > MAX_TIMESTAMP_SCALE) {
                        timestampTzScale = MAX_TIMESTAMP_SCALE;
                        log.warn(
                                "The timestamp_tz column {} type timestamp({}) is out of range, "
                                        + "which exceeds the maximum scale of {}, "
                                        + "it will be converted to timestamp({})",
                                column.getName(),
                                column.getScale(),
                                MAX_TIMESTAMP_SCALE,
                                timestampTzScale);
                    }
                    builder.columnType(String.format("%s(%s)", MYSQL_TIMESTAMP, timestampTzScale));
                    builder.scale(timestampTzScale);
                } else {
                    builder.columnType(MYSQL_TIMESTAMP);
                }
                break;
            default:
                throw CommonError.convertToConnectorTypeError(
                        DatabaseIdentifier.MYSQL,
                        column.getDataType().getSqlType().name(),
                        column.getName());
        }

        return builder.build();
    }

    /**
     * Tells whether a column is a numeric type carrying the {@code UNSIGNED} attribute.
     *
     * <p>MySQL and its compatible dialects only allow {@code UNSIGNED} on numeric types, and the
     * attribute always follows the type name and an optional length / precision part, for example
     * {@code int(10) unsigned} or {@code bigint(20) unsigned zerofill}. Searching the whole {@code
     * COLUMN_TYPE} for the word is not safe, because a {@code SET} or {@code ENUM} column keeps its
     * value list in the same string. {@code mysql.event.sql_mode}, for example, is declared as
     * {@code set('REAL_AS_FLOAT','NO_UNSIGNED_SUBTRACTION',...)}: the literal value name inside
     * that list used to be mistaken for the attribute, which turned the column into the
     * non-existent type {@code SET UNSIGNED} and failed the job during catalog discovery.
     *
     * <p>The guard therefore also takes the server-normalised base type name: only a type that
     * accepts {@code UNSIGNED} is allowed to look for the attribute in the raw type.
     *
     * @param dataType the server-normalised {@code DATA_TYPE}, e.g. {@code int} or {@code set}
     * @param columnType the raw {@code COLUMN_TYPE}, e.g. {@code int(10) unsigned}
     * @return true when columnType is a numeric type carrying the {@code UNSIGNED} attribute
     * @see <a href="https://github.com/apache/seatunnel/issues/10451">issue #10451</a>
     */
    public static boolean isNumericUnsignedColumnType(String dataType, String columnType) {
        if (StringUtils.isBlank(dataType) || StringUtils.isBlank(columnType)) {
            return false;
        }
        return UNSIGNED_BASE_TYPE_NAMES.contains(dataType.trim().toUpperCase(Locale.ROOT))
                && columnType.toLowerCase(Locale.ROOT).contains("unsigned");
    }
}
