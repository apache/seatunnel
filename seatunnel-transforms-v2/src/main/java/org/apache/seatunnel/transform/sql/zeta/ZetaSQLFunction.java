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

package org.apache.seatunnel.transform.sql.zeta;

import org.apache.seatunnel.shade.org.apache.commons.lang3.ArrayUtils;
import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.Pair;

import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.transform.exception.TransformException;
import org.apache.seatunnel.transform.sql.zeta.functions.ArrayFunction;
import org.apache.seatunnel.transform.sql.zeta.functions.CryptoFunction;
import org.apache.seatunnel.transform.sql.zeta.functions.DateTimeFunction;
import org.apache.seatunnel.transform.sql.zeta.functions.JsonFunction;
import org.apache.seatunnel.transform.sql.zeta.functions.MapFunction;
import org.apache.seatunnel.transform.sql.zeta.functions.NumericFunction;
import org.apache.seatunnel.transform.sql.zeta.functions.StringFunction;
import org.apache.seatunnel.transform.sql.zeta.functions.SystemFunction;
import org.apache.seatunnel.transform.sql.zeta.functions.VectorFunction;

import net.sf.jsqlparser.expression.BinaryExpression;
import net.sf.jsqlparser.expression.CaseExpression;
import net.sf.jsqlparser.expression.CastExpression;
import net.sf.jsqlparser.expression.DateTimeLiteralExpression;
import net.sf.jsqlparser.expression.DoubleValue;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.ExtractExpression;
import net.sf.jsqlparser.expression.Function;
import net.sf.jsqlparser.expression.LongValue;
import net.sf.jsqlparser.expression.NullValue;
import net.sf.jsqlparser.expression.Parenthesis;
import net.sf.jsqlparser.expression.SignedExpression;
import net.sf.jsqlparser.expression.StringValue;
import net.sf.jsqlparser.expression.TimeKeyExpression;
import net.sf.jsqlparser.expression.TimezoneExpression;
import net.sf.jsqlparser.expression.TrimFunction;
import net.sf.jsqlparser.expression.WhenClause;
import net.sf.jsqlparser.expression.operators.arithmetic.Addition;
import net.sf.jsqlparser.expression.operators.arithmetic.Concat;
import net.sf.jsqlparser.expression.operators.arithmetic.Division;
import net.sf.jsqlparser.expression.operators.arithmetic.Modulo;
import net.sf.jsqlparser.expression.operators.arithmetic.Multiplication;
import net.sf.jsqlparser.expression.operators.arithmetic.Subtraction;
import net.sf.jsqlparser.expression.operators.relational.ExpressionList;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.statement.select.LateralView;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Consumer;

import static java.util.UUID.randomUUID;
import static org.apache.seatunnel.transform.exception.TransformCommonErrorCode.INPUT_FIELDS_NOT_FOUND;

public class ZetaSQLFunction {
    // ============================internal functions=====================

    // -------------------------string functions----------------------------
    public static final String ASCII = "ASCII";
    public static final String BIT_LENGTH = "BIT_LENGTH";
    public static final String CHAR_LENGTH = "CHAR_LENGTH";
    public static final String LENGTH = "LENGTH";
    public static final String OCTET_LENGTH = "OCTET_LENGTH";
    public static final String CHAR = "CHAR";
    public static final String CHR = "CHR";
    public static final String CONCAT = "CONCAT";
    public static final String CONCAT_WS = "CONCAT_WS";
    public static final String HEXTORAW = "HEXTORAW";
    public static final String RAWTOHEX = "RAWTOHEX";
    public static final String TO_BASE64 = "TO_BASE64";
    public static final String FROM_BASE64 = "FROM_BASE64";
    public static final String INSERT = "INSERT";
    public static final String LOWER = "LOWER";
    public static final String LCASE = "LCASE";
    public static final String BINARY = "BINARY";
    public static final String BYTE = "BYTE";
    public static final String UPPER = "UPPER";
    public static final String UCASE = "UCASE";
    public static final String LEFT = "LEFT";
    public static final String RIGHT = "RIGHT";
    public static final String LOCATE = "LOCATE";
    public static final String INSTR = "INSTR";
    public static final String POSITION = "POSITION";
    public static final String LPAD = "LPAD";
    public static final String RPAD = "RPAD";
    public static final String LTRIM = "LTRIM";
    public static final String RTRIM = "RTRIM";
    public static final String TRIM = "TRIM";
    public static final String REGEXP_REPLACE = "REGEXP_REPLACE";
    public static final String REGEXP_LIKE = "REGEXP_LIKE";
    public static final String REGEXP_SUBSTR = "REGEXP_SUBSTR";
    public static final String REPEAT = "REPEAT";
    public static final String REPLACE = "REPLACE";
    public static final String SOUNDEX = "SOUNDEX";
    public static final String SPACE = "SPACE";
    public static final String SUBSTRING = "SUBSTRING";
    public static final String SUBSTR = "SUBSTR";
    public static final String TO_CHAR = "TO_CHAR";
    public static final String TRANSLATE = "TRANSLATE";
    public static final String SPLIT = "SPLIT";
    public static final String MURMUR64 = "MURMUR64";
    public static final String MD5 = "MD5";

    // -------------------------crypto functions----------------------------
    public static final String AES_ENCRYPT = "AES_ENCRYPT";
    public static final String AES_DECRYPT = "AES_DECRYPT";

    // -------------------------json functions----------------------------
    public static final String GET_JSON_OBJECT = "GET_JSON_OBJECT";

    // -------------------------numeric functions----------------------------
    public static final String ABS = "ABS";
    public static final String ACOS = "ACOS";
    public static final String ASIN = "ASIN";
    public static final String ATAN = "ATAN";
    public static final String COS = "COS";
    public static final String COSH = "COSH";
    public static final String COT = "COT";
    public static final String SIN = "SIN";
    public static final String SINH = "SINH";
    public static final String TAN = "TAN";
    public static final String TANH = "TANH";
    public static final String ATAN2 = "ATAN2";
    public static final String MOD = "MOD";
    public static final String CEIL = "CEIL";
    public static final String CEILING = "CEILING";
    public static final String EXP = "EXP";
    public static final String FLOOR = "FLOOR";
    public static final String LN = "LN";
    public static final String LOG = "LOG";
    public static final String LOG10 = "LOG10";
    public static final String RADIANS = "RADIANS";
    public static final String SQRT = "SQRT";
    public static final String PI = "PI";
    public static final String POWER = "POWER";
    public static final String RAND = "RAND";
    public static final String RANDOM = "RANDOM";
    public static final String ROUND = "ROUND";
    public static final String SIGN = "SIGN";
    public static final String TRUNC = "TRUNC";
    public static final String TRUNCATE = "TRUNCATE";
    public static final String ARRAY_MAX = "ARRAY_MAX";
    public static final String ARRAY_MIN = "ARRAY_MIN";
    public static final String TRIM_SCALE = "TRIM_SCALE";

    // -------------------------time and date functions----------------------------
    public static final String CURRENT_DATE = "CURRENT_DATE";
    public static final String CURRENT_DATE_P = "CURRENT_DATE()";
    public static final String CURRENT_TIME = "CURRENT_TIME";
    public static final String CURRENT_TIME_P = "CURRENT_TIME()";
    public static final String CURRENT_TIMESTAMP = "CURRENT_TIMESTAMP";
    public static final String CURRENT_TIMESTAMP_P = "CURRENT_TIMESTAMP()";
    public static final String NOW = "NOW";
    public static final String DATEADD = "DATEADD";
    public static final String TIMESTAMPADD = "TIMESTAMPADD";
    public static final String DATEDIFF = "DATEDIFF";
    public static final String DATE_TRUNC = "DATE_TRUNC";
    public static final String DAYNAME = "DAYNAME";
    public static final String DAY_OF_MONTH = "DAY_OF_MONTH";
    public static final String DAY_OF_WEEK = "DAY_OF_WEEK";
    public static final String DAY_OF_YEAR = "DAY_OF_YEAR";
    public static final String EXTRACT = "EXTRACT";
    public static final String FORMATDATETIME = "FORMATDATETIME";
    public static final String HOUR = "HOUR";
    public static final String MINUTE = "MINUTE";
    public static final String MONTH = "MONTH";
    public static final String MONTHNAME = "MONTHNAME";
    public static final String PARSEDATETIME = "PARSEDATETIME";
    public static final String TO_DATE = "TO_DATE";
    public static final String IS_DATE = "IS_DATE";
    public static final String QUARTER = "QUARTER";
    public static final String SECOND = "SECOND";
    public static final String WEEK = "WEEK";
    public static final String YEAR = "YEAR";
    public static final String FROM_UNIXTIME = "FROM_UNIXTIME";
    public static final String UNIX_TIMESTAMP = "UNIX_TIMESTAMP";

    // -------------------------lateralView functions----------------------------
    public static final String EXPLODE = "EXPLODE";
    public static final String ARRAY = "ARRAY";
    public static final String MAP = "MAP";

    // -------------------------system functions----------------------------
    public static final String COALESCE = "COALESCE";
    public static final String IFNULL = "IFNULL";
    public static final String NULLIF = "NULLIF";
    public static final String MULTI_IF = "MULTI_IF";
    public static final String IF = "IF";

    public static final String UUID = "UUID";

    public static final String TRY_CAST = "TRY_CAST";

    // -------------------------vector functions----------------------------
    public static final String COSINE_DISTANCE = "COSINE_DISTANCE";
    public static final String L1_DISTANCE = "L1_DISTANCE";
    public static final String L2_DISTANCE = "L2_DISTANCE";
    public static final String VECTOR_DIMS = "VECTOR_DIMS";
    public static final String VECTOR_NORM = "VECTOR_NORM";
    public static final String INNER_PRODUCT = "INNER_PRODUCT";

    public static final String VECTOR_REDUCE = "VECTOR_REDUCE";
    public static final String VECTOR_NORMALIZE = "VECTOR_NORMALIZE";

    private final SeaTunnelRowType inputRowType;

    private final ZetaSQLType zetaSQLType;
    private final ZetaSQLFilter zetaSQLFilter;

    private final List<ZetaUDF> udfList;
    private final ZetaUDFContext udfContext;
    private final Consumer<ZetaUDF> udfInitializer;

    public ZetaSQLFunction(
            SeaTunnelRowType inputRowType, ZetaSQLType zetaSQLType, List<ZetaUDF> udfList) {
        this(inputRowType, zetaSQLType, udfList, null);
    }

    public ZetaSQLFunction(
            SeaTunnelRowType inputRowType,
            ZetaSQLType zetaSQLType,
            List<ZetaUDF> udfList,
            ZetaUDFContext udfContext) {
        this(inputRowType, zetaSQLType, udfList, udfContext, udf -> {});
    }

    ZetaSQLFunction(
            SeaTunnelRowType inputRowType,
            ZetaSQLType zetaSQLType,
            List<ZetaUDF> udfList,
            ZetaUDFContext udfContext,
            Consumer<ZetaUDF> udfInitializer) {
        this.inputRowType = inputRowType;
        this.zetaSQLType = zetaSQLType;
        this.zetaSQLFilter = new ZetaSQLFilter(this, zetaSQLType);
        this.udfList = udfList;
        this.udfContext = udfContext;
        this.udfInitializer = udfInitializer;
    }

    public void updateUDFContext(Object[] fields, SeaTunnelRow row) {
        if (udfContext == null) {
            return;
        }
        udfContext.update(fields, row);
    }

    public Object computeForValue(Expression expression, Object[] inputFields) {
        if (expression instanceof NullValue) {
            return null;
        }
        if (expression instanceof DateTimeLiteralExpression) {
            return computeDateTimeLiteralExpression((DateTimeLiteralExpression) expression);
        }

        if (expression instanceof TrimFunction) {
            TrimFunction function = (TrimFunction) expression;
            Expression innerExpression = function.getExpression();
            List<Object> functionArgs = new ArrayList<>();
            if (innerExpression != null) {
                functionArgs.add(computeForValue(innerExpression, inputFields));
                if (function.getFromExpression() != null) {
                    functionArgs.add(((StringValue) function.getFromExpression()).getValue());
                }
            }
            return executeFunctionExpr(TRIM, functionArgs, expression);
        }
        if (expression instanceof SignedExpression) {
            SignedExpression signedExpression = (SignedExpression) expression;
            if (signedExpression.getSign() == '-') {
                Object value = computeForValue(signedExpression.getExpression(), inputFields);
                if (value == null) {
                    return null;
                }
                if (value instanceof Byte) {
                    return (byte) -((Byte) value);
                }
                if (value instanceof Short) {
                    return (short) -((Short) value);
                }
                if (value instanceof Float) {
                    return -((Float) value);
                }
                if (value instanceof BigDecimal) {
                    return ((BigDecimal) value).negate();
                }
                if (value instanceof Integer) {
                    return -((Integer) value);
                }
                if (value instanceof Long) {
                    return -((Long) value);
                }
                if (value instanceof Double) {
                    return -((Double) value);
                }
                if (value instanceof Number) {
                    return -((Number) value).doubleValue();
                }
            } else if (signedExpression.getSign() == '+') {
                return computeForValue(signedExpression.getExpression(), inputFields);
            }
        }
        if (expression instanceof DoubleValue) {
            return ((DoubleValue) expression).getValue();
        }
        if (expression instanceof LongValue) {
            long longVal = ((LongValue) expression).getValue();
            if (longVal <= Integer.MAX_VALUE && longVal >= Integer.MIN_VALUE) {
                return (int) longVal;
            } else {
                return longVal;
            }
        }
        if (expression instanceof StringValue) {
            return ((StringValue) expression).getNotExcapedValue();
        }
        if (expression instanceof Column) {
            Column columnExp = (Column) expression;
            String columnName = columnExp.getColumnName();
            int index = inputRowType.indexOf(columnName, false);
            if (index == -1
                    && columnName.startsWith(ZetaSQLEngine.ESCAPE_IDENTIFIER)
                    && columnName.endsWith(ZetaSQLEngine.ESCAPE_IDENTIFIER)) {
                columnName = columnName.substring(1, columnName.length() - 1);
                index = inputRowType.indexOf(columnName, false);
            }
            if (index == -1
                    && ("true".equalsIgnoreCase(columnName)
                            || "false".equalsIgnoreCase(columnName))) {
                return Boolean.parseBoolean(columnName);
            }

            if (index != -1) {
                return inputFields[index];
            } else {
                String fullyQualifiedName = columnExp.getFullyQualifiedName();
                String[] columnNames = fullyQualifiedName.split("\\.");
                int deep = columnNames.length;
                SeaTunnelDataType parDataType = inputRowType;
                SeaTunnelRow parRowValues = new SeaTunnelRow(inputFields);
                Object res = parRowValues;
                for (int i = 0; i < deep; i++) {
                    String key = columnNames[i];
                    if (parDataType instanceof MapType) {
                        Map<String, Object> mapValue = ((Map) res);
                        if (mapValue.containsKey(key)) {
                            return mapValue.get(key);
                        } else if (key.startsWith(ZetaSQLEngine.ESCAPE_IDENTIFIER)
                                && key.endsWith(ZetaSQLEngine.ESCAPE_IDENTIFIER)) {
                            key = key.substring(1, key.length() - 1);
                            return mapValue.get(key);
                        }
                        return null;
                    }
                    parRowValues = (SeaTunnelRow) res;
                    int idx = ((SeaTunnelRowType) parDataType).indexOf(key, false);
                    if (idx == -1
                            && key.startsWith(ZetaSQLEngine.ESCAPE_IDENTIFIER)
                            && key.endsWith(ZetaSQLEngine.ESCAPE_IDENTIFIER)) {
                        key = key.substring(1, key.length() - 1);
                        idx = ((SeaTunnelRowType) parDataType).indexOf(key, false);
                    }
                    if (idx == -1) {
                        throw new IllegalArgumentException(
                                String.format("can't find field [%s]", fullyQualifiedName));
                    }
                    parDataType = ((SeaTunnelRowType) parDataType).getFieldType(idx);
                    res = parRowValues.getFields()[idx];
                    if (res == null) {
                        return null;
                    }
                }
                return res;
            }
        }
        if (expression instanceof Function) {
            Function function = (Function) expression;
            String functionName = function.getName();

            // Special handling for MULTI_IF to properly evaluate comparison expressions
            if (isMultiIf(functionName)) {
                return multiIfFunction(function, inputFields);
            }

            // Special handling for IF to properly evaluate comparison expressions
            if (IF.equalsIgnoreCase(functionName)) {
                return ifFunction(function, inputFields);
            }

            // Standard handling for other functions
            ExpressionList<Expression> expressionList =
                    (ExpressionList<Expression>) function.getParameters();
            List<Object> functionArgs = new ArrayList<>();
            if (expressionList != null) {
                for (Expression funcArgExpression : expressionList.getExpressions()) {
                    functionArgs.add(computeForValue(funcArgExpression, inputFields));
                }
            }
            return executeFunctionExpr(functionName, functionArgs, expression);
        }
        if (expression instanceof TimeKeyExpression) {
            return executeTimeKeyExpr(((TimeKeyExpression) expression).getStringValue());
        }
        if (expression instanceof ExtractExpression) {
            ExtractExpression extract = (ExtractExpression) expression;
            List<Object> functionArgs = new ArrayList<>();
            functionArgs.add(computeForValue(extract.getExpression(), inputFields));
            functionArgs.add(extract.getName());
            return executeFunctionExpr(ZetaSQLFunction.EXTRACT, functionArgs, expression);
        }
        if (expression instanceof Parenthesis) {
            Parenthesis parenthesis = (Parenthesis) expression;
            return computeForValue(parenthesis.getExpression(), inputFields);
        }
        // bytes not supported at the moment,use BINARY instead.
        if (expression instanceof CaseExpression) {
            CaseExpression caseExpression = (CaseExpression) expression;
            final Object value = executeCaseExpr(caseExpression, inputFields);
            SeaTunnelDataType<?> type = zetaSQLType.getExpressionType(expression);
            return SystemFunction.castAs(value, type);
        }
        if (expression instanceof BinaryExpression) {
            return executeBinaryExpr((BinaryExpression) expression, inputFields);
        }
        if (expression instanceof CastExpression) {
            CastExpression castExpression = (CastExpression) expression;
            Expression leftExpr = castExpression.getLeftExpression();
            Object leftValue = computeForValue(leftExpr, inputFields);
            if (castExpression.keyword.equalsIgnoreCase(TRY_CAST)) {
                return executeTryCastExpr(castExpression, leftValue);
            }
            return executeCastExpr(castExpression, leftValue);
        }
        if (expression instanceof TimezoneExpression) {
            TimezoneExpression timezoneExpression = (TimezoneExpression) expression;
            Expression leftExpr = timezoneExpression.getLeftExpression();
            Object leftValue = computeForValue(leftExpr, inputFields);
            Object timeZoneId =
                    computeForValue(
                            timezoneExpression.getTimezoneExpressions().get(0), inputFields);
            return DateTimeFunction.atTimeZone((TemporalAccessor) leftValue, timeZoneId);
        }
        throw new TransformException(
                CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                String.format("Unsupported SQL Expression: %s ", expression.toString()));
    }

    public Object executeCaseExpr(CaseExpression caseExpression, Object[] inputFields) {
        Expression switchExpr = caseExpression.getSwitchExpression();
        Object switchValue = switchExpr == null ? null : computeForValue(switchExpr, inputFields);
        for (WhenClause whenClause : caseExpression.getWhenClauses()) {
            Expression whenExpression = whenClause.getWhenExpression();
            final Object when =
                    zetaSQLFilter.isConditionExpr(whenExpression)
                            ? zetaSQLFilter.executeFilter(whenExpression, inputFields)
                            : computeForValue(whenExpression, inputFields);
            // match: case [column] when column1 compare other, add by javalover123
            if (when instanceof Boolean && (boolean) when) {
                return computeForValue(whenClause.getThenExpression(), inputFields);
            } else if (zetaSQLFilter.equalsToExpr(Pair.of(switchValue, when))) {
                return computeForValue(whenClause.getThenExpression(), inputFields);
            }
        }
        final Expression elseExpression = caseExpression.getElseExpression();
        return elseExpression == null ? null : computeForValue(elseExpression, inputFields);
    }

    public Object executeFunctionExpr(
            String functionName, List<Object> args, Expression expression) {
        SeaTunnelDataType<?> targetType = zetaSQLType.getExpressionType(expression);
        BuiltInFunction builtIn = findBuiltInFunction(functionName);
        if (builtIn != null) {
            return builtIn.evaluate(functionName, args, targetType);
        }
        ZetaUDF udf = findUdf(functionName, udfList);
        if (udf != null) {
            udfInitializer.accept(udf);
            if (udf.requiresContext() && udfContext != null) {
                return udf.evaluateWithContext(args, udfContext);
            }
            return udf.evaluate(args);
        }
        throw new TransformException(
                CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                String.format("Unsupported function: %s", functionName));
    }

    /**
     * Finds the SPI provider selected by a parsed function call without evaluating its arguments.
     */
    static ZetaUDF findReferencedUdf(String functionName, List<ZetaUDF> udfList) {
        if (isMultiIf(functionName) || findBuiltInFunction(functionName) != null) {
            return null;
        }
        return findUdf(functionName, udfList);
    }

    private static ZetaUDF findUdf(String functionName, List<ZetaUDF> udfList) {
        for (ZetaUDF udf : udfList) {
            if (udf.functionName().equalsIgnoreCase(functionName)) {
                return udf;
            }
        }
        return null;
    }

    private static boolean isMultiIf(String functionName) {
        return MULTI_IF.equalsIgnoreCase(functionName);
    }

    // Both startup discovery and row evaluation use this lookup. The returned evaluator is
    // called only when processing a row, so discovery never runs a built-in function.
    private static BuiltInFunction findBuiltInFunction(String name) {
        switch (name.toUpperCase(Locale.ROOT)) {
            case ASCII:
                return (functionName, args, targetType) -> StringFunction.ascii(args);
            case BIT_LENGTH:
                return (functionName, args, targetType) -> StringFunction.bitLength(args);
            case CHAR_LENGTH:
            case LENGTH:
                return (functionName, args, targetType) -> StringFunction.charLength(args);
            case OCTET_LENGTH:
                return (functionName, args, targetType) -> StringFunction.octetLength(args);
            case CHAR:
            case CHR:
                return (functionName, args, targetType) -> StringFunction.chr(args);
            case CONCAT:
                return (functionName, args, targetType) -> StringFunction.concat(args);
            case CONCAT_WS:
                return (functionName, args, targetType) -> StringFunction.concatWs(args);
            case HEXTORAW:
                return (functionName, args, targetType) -> StringFunction.hextoraw(args);
            case RAWTOHEX:
                return (functionName, args, targetType) -> StringFunction.rawtohex(args);
            case TO_BASE64:
                return (functionName, args, targetType) -> StringFunction.toBase64(args);
            case FROM_BASE64:
                return (functionName, args, targetType) -> StringFunction.fromBase64(args);
            case INSERT:
                return (functionName, args, targetType) -> StringFunction.insert(args);
            case LOWER:
            case LCASE:
                return (functionName, args, targetType) -> StringFunction.lower(args);
            case UPPER:
            case UCASE:
                return (functionName, args, targetType) -> StringFunction.upper(args);
            case LEFT:
                return (functionName, args, targetType) -> StringFunction.left(args);
            case RIGHT:
                return (functionName, args, targetType) -> StringFunction.right(args);
            case LOCATE:
            case POSITION:
                return (functionName, args, targetType) ->
                        StringFunction.location(functionName, args);
            case INSTR:
                return (functionName, args, targetType) -> StringFunction.instr(args);
            case LPAD:
            case RPAD:
                return (functionName, args, targetType) -> StringFunction.pad(functionName, args);
            case LTRIM:
                return (functionName, args, targetType) -> StringFunction.ltrim(args);
            case RTRIM:
                return (functionName, args, targetType) -> StringFunction.rtrim(args);
            case TRIM:
                return (functionName, args, targetType) -> StringFunction.trim(args);
            case REGEXP_REPLACE:
                return (functionName, args, targetType) -> StringFunction.regexpReplace(args);
            case REGEXP_LIKE:
                return (functionName, args, targetType) -> StringFunction.regexpLike(args);
            case REGEXP_SUBSTR:
                return (functionName, args, targetType) -> StringFunction.regexpSubstr(args);
            case REPEAT:
                return (functionName, args, targetType) -> StringFunction.repeat(args);
            case REPLACE:
                return (functionName, args, targetType) -> StringFunction.replace(args);
            case SOUNDEX:
                return (functionName, args, targetType) -> StringFunction.soundex(args);
            case SPACE:
                return (functionName, args, targetType) -> StringFunction.space(args);
            case SUBSTRING:
            case SUBSTR:
                return (functionName, args, targetType) -> StringFunction.substring(args);
            case TO_CHAR:
                return (functionName, args, targetType) -> StringFunction.toChar(args);
            case TRANSLATE:
                return (functionName, args, targetType) -> StringFunction.translate(args);
            case SPLIT:
                return (functionName, args, targetType) -> StringFunction.split(args);
            case MURMUR64:
                return (functionName, args, targetType) -> StringFunction.murmur64(args);
            case MD5:
                return (functionName, args, targetType) -> StringFunction.md5(args);
            case AES_ENCRYPT:
                return (functionName, args, targetType) -> CryptoFunction.aesEncrypt(args);
            case AES_DECRYPT:
                return (functionName, args, targetType) -> CryptoFunction.aesDecrypt(args);
            case GET_JSON_OBJECT:
                return (functionName, args, targetType) -> JsonFunction.getJsonObject(args);
            case ABS:
                return (functionName, args, targetType) -> NumericFunction.abs(args);
            case ACOS:
                return (functionName, args, targetType) -> NumericFunction.acos(args);
            case ASIN:
                return (functionName, args, targetType) -> NumericFunction.asin(args);
            case ATAN:
                return (functionName, args, targetType) -> NumericFunction.atan(args);
            case COS:
                return (functionName, args, targetType) -> NumericFunction.cos(args);
            case COSH:
                return (functionName, args, targetType) -> NumericFunction.cosh(args);
            case COT:
                return (functionName, args, targetType) -> NumericFunction.cot(args);
            case SIN:
                return (functionName, args, targetType) -> NumericFunction.sin(args);
            case SINH:
                return (functionName, args, targetType) -> NumericFunction.sinh(args);
            case TAN:
                return (functionName, args, targetType) -> NumericFunction.tan(args);
            case TANH:
                return (functionName, args, targetType) -> NumericFunction.tanh(args);
            case ATAN2:
                return (functionName, args, targetType) -> NumericFunction.atan2(args);
            case MOD:
                return (functionName, args, targetType) -> NumericFunction.mod(args);
            case CEIL:
            case CEILING:
                return (functionName, args, targetType) -> NumericFunction.ceil(args);
            case EXP:
                return (functionName, args, targetType) -> NumericFunction.exp(args);
            case FLOOR:
                return (functionName, args, targetType) -> NumericFunction.floor(args);
            case LN:
                return (functionName, args, targetType) -> NumericFunction.ln(args);
            case LOG:
                return (functionName, args, targetType) -> NumericFunction.log(args);
            case LOG10:
                return (functionName, args, targetType) -> NumericFunction.log10(args);
            case RADIANS:
                return (functionName, args, targetType) -> NumericFunction.radians(args);
            case SQRT:
                return (functionName, args, targetType) -> NumericFunction.sqrt(args);
            case PI:
                return (functionName, args, targetType) -> NumericFunction.pi(args);
            case POWER:
                return (functionName, args, targetType) -> NumericFunction.power(args);
            case RAND:
            case RANDOM:
                return (functionName, args, targetType) -> NumericFunction.random(args);
            case ROUND:
                return (functionName, args, targetType) -> NumericFunction.round(args);
            case SIGN:
                return (functionName, args, targetType) -> NumericFunction.sign(args);
            case TRUNC:
            case TRUNCATE:
                return (functionName, args, targetType) -> NumericFunction.trunc(args);
            case TRIM_SCALE:
                return (functionName, args, targetType) -> NumericFunction.trimScale(args);
            case NOW:
                return (functionName, args, targetType) -> DateTimeFunction.currentTimestamp();
            case DATEADD:
            case TIMESTAMPADD:
                return (functionName, args, targetType) -> DateTimeFunction.dateadd(args);
            case DATEDIFF:
                return (functionName, args, targetType) -> DateTimeFunction.datediff(args);
            case DATE_TRUNC:
                return (functionName, args, targetType) -> DateTimeFunction.dateTrunc(args);
            case DAYNAME:
                return (functionName, args, targetType) -> DateTimeFunction.dayname(args);
            case DAY_OF_MONTH:
                return (functionName, args, targetType) -> DateTimeFunction.dayOfMonth(args);
            case DAY_OF_WEEK:
                return (functionName, args, targetType) -> DateTimeFunction.dayOfWeek(args);
            case DAY_OF_YEAR:
                return (functionName, args, targetType) -> DateTimeFunction.dayOfYear(args);
            case FROM_UNIXTIME:
                return (functionName, args, targetType) -> DateTimeFunction.fromUnixTime(args);
            case UNIX_TIMESTAMP:
                return (functionName, args, targetType) -> DateTimeFunction.unixTimestamp(args);
            case EXTRACT:
                return (functionName, args, targetType) -> DateTimeFunction.extract(args);
            case FORMATDATETIME:
                return (functionName, args, targetType) -> DateTimeFunction.formatdatetime(args);
            case HOUR:
                return (functionName, args, targetType) -> DateTimeFunction.hour(args);
            case MINUTE:
                return (functionName, args, targetType) -> DateTimeFunction.minute(args);
            case MONTH:
                return (functionName, args, targetType) -> DateTimeFunction.month(args);
            case MONTHNAME:
                return (functionName, args, targetType) -> DateTimeFunction.monthname(args);
            case PARSEDATETIME:
            case TO_DATE:
                return (functionName, args, targetType) -> DateTimeFunction.parsedatetime(args);
            case IS_DATE:
                return (functionName, args, targetType) -> DateTimeFunction.isDate(args);
            case QUARTER:
                return (functionName, args, targetType) -> DateTimeFunction.quarter(args);
            case SECOND:
                return (functionName, args, targetType) -> DateTimeFunction.second(args);
            case WEEK:
                return (functionName, args, targetType) -> DateTimeFunction.week(args);
            case YEAR:
                return (functionName, args, targetType) -> DateTimeFunction.year(args);
            case COALESCE:
                return (functionName, args, targetType) ->
                        SystemFunction.coalesce(args, targetType);
            case IFNULL:
                return (functionName, args, targetType) -> SystemFunction.ifnull(args, targetType);
            case NULLIF:
                return (functionName, args, targetType) -> SystemFunction.nullif(args);
            case ARRAY:
                return (functionName, args, targetType) -> ArrayFunction.array(args);
            case ARRAY_MAX:
                return (functionName, args, targetType) -> ArrayFunction.arrayMax(args);
            case ARRAY_MIN:
                return (functionName, args, targetType) -> ArrayFunction.arrayMin(args);
            case MAP:
                return (functionName, args, targetType) -> MapFunction.map(args);
            case UUID:
                return (functionName, args, targetType) -> randomUUID().toString();
            case COSINE_DISTANCE:
                return (functionName, args, targetType) -> VectorFunction.cosineDistance(args);
            case L1_DISTANCE:
                return (functionName, args, targetType) -> VectorFunction.l1Distance(args);
            case L2_DISTANCE:
                return (functionName, args, targetType) -> VectorFunction.l2Distance(args);
            case VECTOR_DIMS:
                return (functionName, args, targetType) -> VectorFunction.vectorDims(args);
            case VECTOR_NORM:
                return (functionName, args, targetType) -> VectorFunction.vectorNorm(args);
            case INNER_PRODUCT:
                return (functionName, args, targetType) -> VectorFunction.innerProduct(args);
            case VECTOR_REDUCE:
                return (functionName, args, targetType) ->
                        VectorFunction.vectorReduce(
                                args.get(0), (Integer) args.get(1), (String) args.get(2));
            case VECTOR_NORMALIZE:
                return (functionName, args, targetType) ->
                        VectorFunction.vectorNormalize(args.get(0));
            default:
                return null;
        }
    }

    @FunctionalInterface
    private interface BuiltInFunction {
        Object evaluate(String name, List<Object> args, SeaTunnelDataType<?> targetType);
    }

    public Object executeTimeKeyExpr(String timeKeyExpr) {
        switch (timeKeyExpr.toUpperCase(Locale.ROOT)) {
            case CURRENT_DATE:
            case CURRENT_DATE_P:
                return DateTimeFunction.currentDate();
            case CURRENT_TIME:
            case CURRENT_TIME_P:
                return DateTimeFunction.currentTime();
            case CURRENT_TIMESTAMP:
            case CURRENT_TIMESTAMP_P:
                return DateTimeFunction.currentTimestamp();
        }
        throw new TransformException(
                CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                String.format("Unsupported TimeKey expression: %s", timeKeyExpr));
    }

    public Object executeCastExpr(CastExpression castExpression, Object arg) {
        String dataType = castExpression.getColDataType().getDataType();
        List<Object> args = new ArrayList<>(2);
        args.add(arg);
        args.add(dataType.toUpperCase(Locale.ROOT));
        if (dataType.equalsIgnoreCase("DECIMAL")) {
            List<String> ps = castExpression.getColDataType().getArgumentsStringList();
            args.add(Integer.parseInt(ps.get(0)));
            args.add(Integer.parseInt(ps.get(1)));
        }
        return SystemFunction.castAs(args);
    }

    private Object executeTryCastExpr(CastExpression castExpression, Object arg) {
        try {
            return this.executeCastExpr(castExpression, arg);
        } catch (Exception e) {
            return null;
        }
    }

    private Object executeBinaryExpr(BinaryExpression binaryExpression, Object[] inputFields) {
        if (binaryExpression instanceof Concat) {
            Concat concat = (Concat) binaryExpression;
            Expression leftExpr = concat.getLeftExpression();
            Expression rightExpr = concat.getRightExpression();
            Function function = new Function();
            function.setName(ZetaSQLFunction.CONCAT);
            ExpressionList expressionList = new ExpressionList();
            expressionList.setExpressions(new ArrayList<>());
            expressionList.getExpressions().add(leftExpr);
            expressionList.getExpressions().add(rightExpr);
            function.setParameters(expressionList);
            return computeForValue(function, inputFields);
        }
        Number leftValue =
                (Number) computeForValue(binaryExpression.getLeftExpression(), inputFields);
        Number rightValue =
                (Number) computeForValue(binaryExpression.getRightExpression(), inputFields);
        if (leftValue == null || rightValue == null) {
            return null;
        }
        SeaTunnelDataType<?> resultType = zetaSQLType.getExpressionType(binaryExpression);
        if (resultType.getSqlType() == SqlType.INT) {
            if (binaryExpression instanceof Addition) {
                return leftValue.intValue() + rightValue.intValue();
            }
            if (binaryExpression instanceof Subtraction) {
                return leftValue.intValue() - rightValue.intValue();
            }
            if (binaryExpression instanceof Multiplication) {
                return leftValue.intValue() * rightValue.intValue();
            }
            if (binaryExpression instanceof Division) {
                return leftValue.intValue() / rightValue.intValue();
            }
            if (binaryExpression instanceof Modulo) {
                return leftValue.intValue() % rightValue.intValue();
            }
        }
        if (resultType.getSqlType() == SqlType.DECIMAL) {
            BigDecimal leftBigDecimal = NumericFunction.toBigDecimal(leftValue);
            BigDecimal rightBigDecimal = NumericFunction.toBigDecimal(rightValue);
            if (binaryExpression instanceof Addition) {
                return leftBigDecimal.add(rightBigDecimal);
            }
            if (binaryExpression instanceof Subtraction) {
                return leftBigDecimal.subtract(rightBigDecimal);
            }
            if (binaryExpression instanceof Multiplication) {
                // BigDecimal.multiply returns a value whose scale is leftScale + rightScale,
                // but the column type declared for this expression is
                // DECIMAL(max(precision), max(scale)). Normalise to the declared scale, as
                // Division already does, so the emitted value matches the schema the transform
                // advertises: a sink that encodes against that schema (Parquet through Avro,
                // for example) rejects a value whose scale differs from the declared one.
                DecimalType decimalType = (DecimalType) resultType;
                return leftBigDecimal
                        .multiply(rightBigDecimal)
                        .setScale(decimalType.getScale(), RoundingMode.HALF_UP);
            }
            if (binaryExpression instanceof Division) {
                if (rightBigDecimal.signum() == 0) {
                    // BigDecimal.divide would throw a bare ArithmeticException("/ by zero") with
                    // no indication of which expression produced it. MOD already reports this as
                    // a TransformException; do the same here, and name the expression.
                    throw new TransformException(
                            CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                            String.format("Division by zero in expression: %s", binaryExpression));
                }
                DecimalType decimalType = (DecimalType) resultType;
                return leftBigDecimal.divide(
                        rightBigDecimal, decimalType.getScale(), RoundingMode.HALF_UP);
            }
            if (binaryExpression instanceof Modulo) {
                List<Object> args = new ArrayList<>();
                args.add(leftValue);
                args.add(rightValue);
                return NumericFunction.mod(args);
            }
        }
        if (resultType.getSqlType() == SqlType.DOUBLE) {
            if (binaryExpression instanceof Addition) {
                return leftValue.doubleValue() + rightValue.doubleValue();
            }
            if (binaryExpression instanceof Subtraction) {
                return leftValue.doubleValue() - rightValue.doubleValue();
            }
            if (binaryExpression instanceof Multiplication) {
                return leftValue.doubleValue() * rightValue.doubleValue();
            }
            if (binaryExpression instanceof Division) {
                return leftValue.doubleValue() / rightValue.doubleValue();
            }
            if (binaryExpression instanceof Modulo) {
                return leftValue.doubleValue() % rightValue.doubleValue();
            }
        }
        if (resultType.getSqlType() == SqlType.BIGINT) {
            if (binaryExpression instanceof Addition) {
                return leftValue.longValue() + rightValue.longValue();
            }
            if (binaryExpression instanceof Subtraction) {
                return leftValue.longValue() - rightValue.longValue();
            }
            if (binaryExpression instanceof Multiplication) {
                return leftValue.longValue() * rightValue.longValue();
            }
            if (binaryExpression instanceof Division) {
                return leftValue.longValue() / rightValue.longValue();
            }
            if (binaryExpression instanceof Modulo) {
                return leftValue.longValue() % rightValue.longValue();
            }
        }
        throw new TransformException(
                CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                String.format("Unsupported SQL Expression: %s ", binaryExpression));
    }

    public List<SeaTunnelRow> lateralView(
            List<SeaTunnelRow> seaTunnelRows,
            List<LateralView> lateralViews,
            SeaTunnelRowType outRowType) {
        for (LateralView lateralView : lateralViews) {
            Function function = lateralView.getGeneratorFunction();
            boolean isUsingOuter = lateralView.isUsingOuter();
            String functionName = function.getName();
            String alias = lateralView.getColumnAlias().getName();
            if (EXPLODE.equalsIgnoreCase(functionName)) {
                seaTunnelRows = explode(seaTunnelRows, function, outRowType, isUsingOuter, alias);
            } else {
                throw new SeaTunnelRuntimeException(
                        CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                        "Transform config error! UnSupport function:" + functionName);
            }
        }

        return seaTunnelRows;
    }

    private List<SeaTunnelRow> explode(
            List<SeaTunnelRow> seaTunnelRows,
            Function lateralViewFunction,
            SeaTunnelRowType outRowType,
            boolean isUsingOuter,
            String alias) {
        ExpressionList<?> expressions = lateralViewFunction.getParameters();
        int aliasFieldIndex = outRowType.indexOf(alias);
        for (Expression expression : expressions) {
            if (expression instanceof Column) {
                String column = ((Column) expression).getColumnName();
                List<SeaTunnelRow> next = new ArrayList<>();
                for (SeaTunnelRow row : seaTunnelRows) {
                    int fieldIndex = outRowType.indexOf(column);
                    Object splitFieldValue = row.getField(fieldIndex);
                    transformExplodeValue(
                            splitFieldValue,
                            outRowType,
                            isUsingOuter,
                            next,
                            aliasFieldIndex,
                            row,
                            expression);
                }
                seaTunnelRows = next;
            } else if (expression instanceof Function) {
                List<SeaTunnelRow> next = new ArrayList<>();
                for (SeaTunnelRow row : seaTunnelRows) {
                    updateUDFContext(row.getFields(), row);
                    Object splitFieldValue = computeForValue(expression, row.getFields());
                    transformExplodeValue(
                            splitFieldValue,
                            outRowType,
                            isUsingOuter,
                            next,
                            aliasFieldIndex,
                            row,
                            expression);
                }
                seaTunnelRows = next;
            }
        }
        return seaTunnelRows;
    }

    private void transformExplodeValue(
            Object splitFieldValue,
            SeaTunnelRowType outRowType,
            boolean isUsingOuter,
            List<SeaTunnelRow> next,
            int aliasFieldIndex,
            SeaTunnelRow row,
            Expression expression) {
        if (splitFieldValue == null) {
            if (isUsingOuter) {
                next.add(
                        copySeaTunnelRowWithNewValue(
                                outRowType.getTotalFields(), row, aliasFieldIndex, null));
            }
            return;
        }
        if (splitFieldValue.getClass().isArray()) {
            if (ArrayUtils.isEmpty((Object[]) splitFieldValue)) {
                if (isUsingOuter) {
                    next.add(
                            copySeaTunnelRowWithNewValue(
                                    outRowType.getTotalFields(), row, aliasFieldIndex, null));
                }
                return;
            }
            for (Object fieldValue : (Object[]) splitFieldValue) {

                if (!isUsingOuter && fieldValue == null) {
                    continue;
                }
                next.add(
                        copySeaTunnelRowWithNewValue(
                                outRowType.getTotalFields(), row, aliasFieldIndex, fieldValue));
            }
        } else {
            throw new SeaTunnelRuntimeException(
                    CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                    "Transform config error! UnSupport explode function:"
                            + ((Function) expression).getName());
        }
    }

    private SeaTunnelRow copySeaTunnelRowWithNewValue(
            int length, SeaTunnelRow row, int fieldIndex, Object fieldValue) {
        Object[] fields = new Object[length];
        System.arraycopy(row.getFields(), 0, fields, 0, row.getFields().length);
        SeaTunnelRow outputRow = new SeaTunnelRow(fields);
        outputRow.setRowKind(row.getRowKind());
        outputRow.setTableId(row.getTableId());
        outputRow.setOptions(row.getOptions());
        outputRow.setField(fieldIndex, fieldValue);
        return outputRow;
    }

    public SeaTunnelRowType lateralViewMapping(
            String[] fieldNames,
            SeaTunnelDataType<?>[] seaTunnelDataTypes,
            List<LateralView> lateralViews,
            List<String> inputColumnsMapping) {
        for (LateralView lateralView : lateralViews) {
            Function function = lateralView.getGeneratorFunction();
            String functionName = function.getName();
            String alias = lateralView.getColumnAlias().getName();
            if (EXPLODE.equalsIgnoreCase(functionName)) {
                ExpressionList<?> expressions = function.getParameters();
                int aliasIndex = Arrays.asList(fieldNames).indexOf(alias);
                for (Expression expression : expressions) {
                    if (expression instanceof Column) {
                        String column = ((Column) expression).getColumnName();
                        int columnIndex = Arrays.asList(fieldNames).indexOf(column);
                        if (columnIndex == -1) {
                            throw new TransformException(
                                    INPUT_FIELDS_NOT_FOUND,
                                    "Lateral view field must be in select item:" + fieldNames);
                        }
                        ArrayType arrayType = (ArrayType) seaTunnelDataTypes[columnIndex];
                        SeaTunnelDataType seaTunnelDataType =
                                PhysicalColumn.of(
                                                column,
                                                arrayType.getElementType(),
                                                200,
                                                true,
                                                "",
                                                "")
                                        .getDataType();
                        if (aliasIndex == -1) {
                            fieldNames = ArrayUtils.add(fieldNames, alias);
                            seaTunnelDataTypes =
                                    ArrayUtils.add(seaTunnelDataTypes, seaTunnelDataType);
                            inputColumnsMapping.add(alias);
                        } else {
                            seaTunnelDataTypes[columnIndex] = seaTunnelDataType;
                        }
                    } else {

                        ArrayType arrayType = (ArrayType) zetaSQLType.getExpressionType(expression);

                        if (aliasIndex == -1) {
                            fieldNames = ArrayUtils.add(fieldNames, alias);
                            seaTunnelDataTypes =
                                    ArrayUtils.add(seaTunnelDataTypes, arrayType.getElementType());
                            inputColumnsMapping.add(alias);
                        }
                    }
                }
            } else {
                throw new SeaTunnelRuntimeException(
                        CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                        "Transform config error! UnSupport function:" + functionName);
            }
        }
        return new SeaTunnelRowType(fieldNames, seaTunnelDataTypes);
    }

    private Object multiIfFunction(Function function, Object[] inputFields) {
        ExpressionList<Expression> expressionList =
                (ExpressionList<Expression>) function.getParameters();
        if (expressionList == null
                || expressionList.getExpressions() == null
                || expressionList.getExpressions().isEmpty()) {
            throw new TransformException(
                    CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                    "MULTI_IF function requires parameters");
        }

        List<Expression> expressions = expressionList.getExpressions();
        if (expressions.size() < 3 || expressions.size() % 2 == 0) {
            throw new TransformException(
                    CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                    String.format(
                            "MULTI_IF function requires at least 3 arguments and an odd number of arguments: %s",
                            function));
        }

        // Process pairs of condition-result with special handling for comparison expressions
        for (int i = 0; i < expressions.size() - 1; i += 2) {
            Expression conditionExpr = expressions.get(i);
            Object conditionResult;

            // Special handling for comparison expressions
            if (conditionExpr instanceof BinaryExpression
                    && zetaSQLFilter.isConditionExpr(conditionExpr)) {
                conditionResult = zetaSQLFilter.executeFilter(conditionExpr, inputFields);
            } else {
                conditionResult = computeForValue(conditionExpr, inputFields);
            }

            if (conditionResult instanceof Boolean && (Boolean) conditionResult) {
                // Condition is true, evaluate and return the corresponding result
                return computeForValue(expressions.get(i + 1), inputFields);
            }
        }

        // No condition was true, evaluate and return the default value (last argument)
        return computeForValue(expressions.get(expressions.size() - 1), inputFields);
    }

    /**
     * Evaluates {@code IF(condition, trueValue, falseValue)}. Any boolean-typed condition
     * expression (comparison, {@code IS NULL}, {@code IN}, {@code LIKE}, boolean combinations, with
     * or without parentheses) is evaluated through the filter evaluator; a bare boolean column
     * keeps the value path so a null value is treated as false, and a non-null non-boolean
     * condition is an error. Type inference for both branches is eager during planning, but per row
     * only the selected branch is evaluated, and a selected value already of the resolved common
     * result type is returned unchanged, so identity-sensitive values such as byte arrays, arrays
     * and maps survive; other values are converted to the common type following CAST semantics.
     */
    private Object ifFunction(Function function, Object[] inputFields) {
        ExpressionList<Expression> expressionList =
                (ExpressionList<Expression>) function.getParameters();
        if (expressionList == null
                || expressionList.getExpressions() == null
                || expressionList.getExpressions().size() != 3) {
            throw new TransformException(
                    CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                    String.format("IF function requires exactly 3 arguments: %s", function));
        }

        List<Expression> expressions = expressionList.getExpressions();
        Expression conditionExpr = expressions.get(0);
        Object conditionResult;

        Expression unwrappedCondition = conditionExpr;
        while (unwrappedCondition instanceof Parenthesis) {
            unwrappedCondition = ((Parenthesis) unwrappedCondition).getExpression();
        }
        if (zetaSQLFilter.isConditionExpr(conditionExpr)
                && !(unwrappedCondition instanceof Column)) {
            conditionResult = zetaSQLFilter.executeFilter(conditionExpr, inputFields);
        } else {
            conditionResult = computeForValue(conditionExpr, inputFields);
        }

        if (conditionResult != null && !(conditionResult instanceof Boolean)) {
            throw new TransformException(
                    CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                    String.format(
                            "IF function condition must be boolean, but was %s",
                            conditionResult.getClass().getSimpleName()));
        }

        Expression branchExpr =
                Boolean.TRUE.equals(conditionResult) ? expressions.get(1) : expressions.get(2);
        Object result = computeForValue(branchExpr, inputFields);
        SeaTunnelDataType<?> resultType = zetaSQLType.getExpressionType(function);
        if (result == null || resultType.equals(zetaSQLType.getExpressionType(branchExpr))) {
            return result;
        }
        return SystemFunction.castAs(result, resultType);
    }

    private Object computeDateTimeLiteralExpression(DateTimeLiteralExpression expression) {
        String value = expression.getValue();
        if (value.startsWith("'") && value.endsWith("'")) {
            value = value.substring(1, value.length() - 1);
        }

        DateTimeLiteralExpression.DateTime type = expression.getType();
        switch (type) {
            case DATE:
                return LocalDate.parse(value);
            case TIME:
                return LocalTime.parse(value);
            case TIMESTAMP:
                return LocalDateTime.parse(value);
            case TIMESTAMPTZ:
                return OffsetDateTime.parse(value);
            default:
                throw new TransformException(
                        CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                        String.format("Unsupported DateTime type: %s", type));
        }
    }
}
