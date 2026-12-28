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

import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.api.table.type.VectorType;
import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.transform.exception.TransformException;
import org.apache.seatunnel.transform.sql.zeta.functions.ArrayFunction;
import org.apache.seatunnel.transform.sql.zeta.functions.CastFunction;
import org.apache.seatunnel.transform.sql.zeta.functions.MapFunction;

import org.apache.commons.collections4.CollectionUtils;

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
import net.sf.jsqlparser.expression.operators.arithmetic.Concat;
import net.sf.jsqlparser.expression.operators.conditional.AndExpression;
import net.sf.jsqlparser.expression.operators.conditional.OrExpression;
import net.sf.jsqlparser.expression.operators.relational.ComparisonOperator;
import net.sf.jsqlparser.expression.operators.relational.ExpressionList;
import net.sf.jsqlparser.expression.operators.relational.InExpression;
import net.sf.jsqlparser.expression.operators.relational.IsNullExpression;
import net.sf.jsqlparser.expression.operators.relational.LikeExpression;
import net.sf.jsqlparser.expression.operators.relational.NotEqualsTo;
import net.sf.jsqlparser.schema.Column;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

public class ZetaSQLType {

    private final SeaTunnelRowType inputRowType;

    private final List<ZetaUDF> udfList;

    public ZetaSQLType(SeaTunnelRowType inputRowType, List<ZetaUDF> udfList) {
        this.inputRowType = inputRowType;
        this.udfList = udfList;
    }

    public SeaTunnelDataType<?> getExpressionType(Expression expression) {
        if (expression instanceof NullValue) {
            return BasicType.VOID_TYPE;
        }
        if (expression instanceof SignedExpression) {
            return getExpressionType(((SignedExpression) expression).getExpression());
        }
        if (expression instanceof DoubleValue) {
            return BasicType.DOUBLE_TYPE;
        }
        if (expression instanceof LongValue) {
            long longVal = ((LongValue) expression).getValue();
            if (longVal <= Integer.MAX_VALUE && longVal >= Integer.MIN_VALUE) {
                return BasicType.INT_TYPE;
            }
            return BasicType.LONG_TYPE;
        }
        if (expression instanceof StringValue) {
            return BasicType.STRING_TYPE;
        }
        if (expression instanceof DateTimeLiteralExpression) {
            DateTimeLiteralExpression.DateTime type =
                    ((DateTimeLiteralExpression) expression).getType();
            switch (type) {
                case DATE:
                    return LocalTimeType.LOCAL_DATE_TYPE;
                case TIME:
                    return LocalTimeType.LOCAL_TIME_TYPE;
                case TIMESTAMP:
                    return LocalTimeType.LOCAL_DATE_TIME_TYPE;
                case TIMESTAMPTZ:
                    return LocalTimeType.OFFSET_DATE_TIME_TYPE;
                default:
                    throw new TransformException(
                            CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                            String.format("Unsupported DateTime type: %s", type));
            }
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
                return BasicType.BOOLEAN_TYPE;
            }
            if (index != -1) {
                return inputRowType.getFieldType(index);
            } else {
                // fullback logical to handel struct query.
                String fullyQualifiedName = columnExp.getFullyQualifiedName();
                String[] columnNames = fullyQualifiedName.split("\\.");
                int deep = columnNames.length;
                SeaTunnelRowType parRowType = inputRowType;
                SeaTunnelDataType<?> fieldTypeRes = null;
                for (int i = 0; i < deep; i++) {
                    String key = columnNames[i];
                    int idx = parRowType.indexOf(key, false);
                    if (idx == -1
                            && key.startsWith(ZetaSQLEngine.ESCAPE_IDENTIFIER)
                            && key.endsWith(ZetaSQLEngine.ESCAPE_IDENTIFIER)) {
                        key = key.substring(1, key.length() - 1);
                        idx = parRowType.indexOf(key, false);
                    }
                    if (idx == -1) {
                        throw new IllegalArgumentException(
                                String.format("can't find field [%s]", fullyQualifiedName));
                    }
                    fieldTypeRes = parRowType.getFieldType(idx);
                    if (fieldTypeRes instanceof SeaTunnelRowType) {
                        parRowType = (SeaTunnelRowType) fieldTypeRes;
                    } else if (fieldTypeRes instanceof MapType) {
                        if (i < deep - 2) {
                            throw new IllegalArgumentException(
                                    "For now, when you query map field with inner query, it must be latest field or latest struct field! Please modify your query!");
                        }
                        if (i == deep - 1) {
                            return fieldTypeRes;
                        } else {
                            return ((MapType<?, ?>) fieldTypeRes).getValueType();
                        }
                    }
                }
                return fieldTypeRes;
            }
        }
        if (expression instanceof Function) {
            return getFunctionType((Function) expression);
        }
        if (expression instanceof TrimFunction) {
            return BasicType.STRING_TYPE;
        }
        if (expression instanceof TimeKeyExpression) {
            return getTimeKeyExprType((TimeKeyExpression) expression);
        }
        if (expression instanceof ExtractExpression) {
            return BasicType.INT_TYPE;
        }
        if (expression instanceof Parenthesis) {
            Parenthesis parenthesis = (Parenthesis) expression;
            return getExpressionType(parenthesis.getExpression());
        }
        if (expression instanceof Concat) {
            return BasicType.STRING_TYPE;
        }

        if (expression instanceof CaseExpression) {
            return getCaseType((CaseExpression) expression);
        }
        if (expression instanceof ComparisonOperator
                || expression instanceof IsNullExpression
                || expression instanceof InExpression
                || expression instanceof LikeExpression
                || expression instanceof AndExpression
                || expression instanceof OrExpression
                || expression instanceof NotEqualsTo) {
            return BasicType.BOOLEAN_TYPE;
        }

        if (expression instanceof CastExpression) {
            CastExpression castExpression = (CastExpression) expression;
            Expression leftExpression = castExpression.getLeftExpression();
            SqlType originType = getExpressionType(leftExpression).getSqlType();
            return CastFunction.getCastType(originType, castExpression.getColDataType());
        }

        if (expression instanceof BinaryExpression) {
            BinaryExpression binaryExpression = (BinaryExpression) expression;
            SeaTunnelDataType<?> leftType = getExpressionType(binaryExpression.getLeftExpression());
            SeaTunnelDataType<?> rightType =
                    getExpressionType(binaryExpression.getRightExpression());
            if ((leftType.getSqlType() == SqlType.TINYINT
                            || leftType.getSqlType() == SqlType.SMALLINT
                            || leftType.getSqlType() == SqlType.INT)
                    && (rightType.getSqlType() == SqlType.TINYINT
                            || rightType.getSqlType() == SqlType.SMALLINT
                            || rightType.getSqlType() == SqlType.INT)) {
                return BasicType.INT_TYPE;
            }
            if ((leftType.getSqlType() == SqlType.TINYINT
                            || leftType.getSqlType() == SqlType.SMALLINT
                            || leftType.getSqlType() == SqlType.INT
                            || leftType.getSqlType() == SqlType.BIGINT)
                    && rightType.getSqlType() == SqlType.BIGINT) {
                return BasicType.LONG_TYPE;
            }
            if ((rightType.getSqlType() == SqlType.TINYINT
                            || rightType.getSqlType() == SqlType.SMALLINT
                            || rightType.getSqlType() == SqlType.INT
                            || rightType.getSqlType() == SqlType.BIGINT)
                    && leftType.getSqlType() == SqlType.BIGINT) {
                return BasicType.LONG_TYPE;
            }
            if (leftType.getSqlType() == SqlType.DECIMAL
                    || rightType.getSqlType() == SqlType.DECIMAL) {
                int precision = 0;
                int scale = 0;
                if (leftType.getSqlType() == SqlType.DECIMAL) {
                    DecimalType decimalType = (DecimalType) leftType;
                    precision = decimalType.getPrecision();
                    scale = decimalType.getScale();
                }
                if (rightType.getSqlType() == SqlType.DECIMAL) {
                    DecimalType decimalType = (DecimalType) rightType;
                    precision = Math.max(decimalType.getPrecision(), precision);
                    scale = Math.max(decimalType.getScale(), scale);
                }
                return new DecimalType(precision, scale);
            }
            if ((leftType.getSqlType() == SqlType.FLOAT || leftType.getSqlType() == SqlType.DOUBLE)
                    || (rightType.getSqlType() == SqlType.FLOAT
                            || rightType.getSqlType() == SqlType.DOUBLE)) {
                return BasicType.DOUBLE_TYPE;
            }
        }
        if (expression instanceof TimezoneExpression) {
            return LocalTimeType.OFFSET_DATE_TIME_TYPE;
        }
        throw new TransformException(
                CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                String.format("Unsupported SQL Expression: %s ", expression.toString()));
    }

    public boolean isNumberType(SqlType type) {
        return type.compareTo(SqlType.TINYINT) >= 0 && type.compareTo(SqlType.DECIMAL) <= 0;
    }

    public SeaTunnelDataType<?> getMaxType(
            SeaTunnelDataType<?> leftType, SeaTunnelDataType<?> rightType) {
        if (leftType == null || BasicType.VOID_TYPE.equals(leftType)) {
            return rightType;
        }
        if (rightType == null || BasicType.VOID_TYPE.equals(rightType)) {
            return leftType;
        }
        if (leftType.equals(rightType)) {
            return leftType;
        }

        final boolean isAllNumber =
                isNumberType(leftType.getSqlType()) && isNumberType(rightType.getSqlType());
        if (!isAllNumber) {
            throw new TransformException(
                    CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                    leftType + " type not compatible " + rightType);
        }

        if (leftType.getSqlType() == SqlType.DECIMAL || rightType.getSqlType() == SqlType.DECIMAL) {
            int precision = 0;
            int scale = 0;
            if (leftType.getSqlType() == SqlType.DECIMAL) {
                DecimalType decimalType = (DecimalType) leftType;
                precision = decimalType.getPrecision();
                scale = decimalType.getScale();
            }
            if (rightType.getSqlType() == SqlType.DECIMAL) {
                DecimalType decimalType = (DecimalType) rightType;
                precision = Math.max(decimalType.getPrecision(), precision);
                scale = Math.max(decimalType.getScale(), scale);
            }
            return new DecimalType(precision, scale);
        }
        return leftType.getSqlType().compareTo(rightType.getSqlType()) <= 0 ? rightType : leftType;
    }

    public SeaTunnelDataType<?> getMaxType(Collection<SeaTunnelDataType<?>> types) {
        if (CollectionUtils.isEmpty(types)) {
            throw new TransformException(
                    CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                    "getMaxType parameter is null");
        }
        Iterator<SeaTunnelDataType<?>> iterator = types.iterator();
        SeaTunnelDataType<?> result = iterator.next();
        while (iterator.hasNext()) {
            result = getMaxType(result, iterator.next());
        }
        return result;
    }

    /**
     * Resolves the common result type of the two value branches of {@code IF}. A {@code NULL}
     * literal branch is transparent. Unlike {@link #getMaxType(SeaTunnelDataType,
     * SeaTunnelDataType)}, a string branch widens the result to STRING (the other branch is
     * rendered as text, following CAST semantics), so a string branch can be mixed with a numeric
     * branch. Decimal operands are merged exactly so no branch value is truncated, as described in
     * {@link #mergeIfDecimalType}.
     */
    private SeaTunnelDataType<?> getIfCommonType(
            SeaTunnelDataType<?> trueType, SeaTunnelDataType<?> falseType) {
        if (trueType == null || BasicType.VOID_TYPE.equals(trueType)) {
            return falseType;
        }
        if (falseType == null || BasicType.VOID_TYPE.equals(falseType)) {
            return trueType;
        }
        if (trueType.equals(falseType)) {
            return trueType;
        }
        if (BasicType.STRING_TYPE.equals(trueType) || BasicType.STRING_TYPE.equals(falseType)) {
            return BasicType.STRING_TYPE;
        }
        SeaTunnelDataType<?> decimalMergedType = mergeIfDecimalType(trueType, falseType);
        if (decimalMergedType != null) {
            return decimalMergedType;
        }
        return getMaxType(trueType, falseType);
    }

    /**
     * Merges a decimal branch type with the other branch type of {@code IF}, or returns null when
     * neither branch type is decimal. The merged precision keeps the wider integer part, so a
     * DECIMAL(10,2) branch combined with a DECIMAL(10,8) branch resolves to DECIMAL(16,8) rather
     * than truncating the integer part, and an integer branch contributes its full digit width
     * (TINYINT 3, SMALLINT 5, INT 10, BIGINT 19). A FLOAT or DOUBLE branch resolves to DOUBLE
     * following CAST semantics.
     */
    private SeaTunnelDataType<?> mergeIfDecimalType(
            SeaTunnelDataType<?> trueType, SeaTunnelDataType<?> falseType) {
        DecimalType decimalType;
        SeaTunnelDataType<?> otherType;
        if (trueType.getSqlType() == SqlType.DECIMAL) {
            decimalType = (DecimalType) trueType;
            otherType = falseType;
        } else if (falseType.getSqlType() == SqlType.DECIMAL) {
            decimalType = (DecimalType) falseType;
            otherType = trueType;
        } else {
            return null;
        }
        int decimalIntegerDigits = decimalType.getPrecision() - decimalType.getScale();
        if (otherType.getSqlType() == SqlType.DECIMAL) {
            DecimalType otherDecimalType = (DecimalType) otherType;
            int otherIntegerDigits = otherDecimalType.getPrecision() - otherDecimalType.getScale();
            int scale = Math.max(decimalType.getScale(), otherDecimalType.getScale());
            return new DecimalType(
                    Math.max(decimalIntegerDigits, otherIntegerDigits) + scale, scale);
        }
        switch (otherType.getSqlType()) {
            case TINYINT:
                return new DecimalType(
                        Math.max(decimalIntegerDigits, 3) + decimalType.getScale(),
                        decimalType.getScale());
            case SMALLINT:
                return new DecimalType(
                        Math.max(decimalIntegerDigits, 5) + decimalType.getScale(),
                        decimalType.getScale());
            case INT:
                return new DecimalType(
                        Math.max(decimalIntegerDigits, 10) + decimalType.getScale(),
                        decimalType.getScale());
            case BIGINT:
                return new DecimalType(
                        Math.max(decimalIntegerDigits, 19) + decimalType.getScale(),
                        decimalType.getScale());
            case FLOAT:
            case DOUBLE:
                return BasicType.DOUBLE_TYPE;
            default:
                return null;
        }
    }

    private SeaTunnelDataType<?> getCaseType(CaseExpression caseExpression) {
        final Collection<SeaTunnelDataType<?>> types =
                caseExpression.getWhenClauses().stream()
                        .map(WhenClause::getThenExpression)
                        .map(this::getExpressionType)
                        .collect(Collectors.toSet());
        if (caseExpression.getElseExpression() != null) {
            types.add(getExpressionType(caseExpression.getElseExpression()));
        }
        return getMaxType(types);
    }

    private SeaTunnelDataType<?> getFunctionType(Function function) {
        switch (function.getName().toUpperCase(Locale.ROOT)) {
            case ZetaSQLFunction.CHAR:
            case ZetaSQLFunction.CHR:
            case ZetaSQLFunction.CONCAT:
            case ZetaSQLFunction.CONCAT_WS:
            case ZetaSQLFunction.HEXTORAW:
            case ZetaSQLFunction.RAWTOHEX:
            case ZetaSQLFunction.MD5:
            case ZetaSQLFunction.TO_BASE64:
            case ZetaSQLFunction.FROM_BASE64:
            case ZetaSQLFunction.INSERT:
            case ZetaSQLFunction.LOWER:
            case ZetaSQLFunction.LCASE:
            case ZetaSQLFunction.UPPER:
            case ZetaSQLFunction.UCASE:
            case ZetaSQLFunction.LEFT:
            case ZetaSQLFunction.RIGHT:
            case ZetaSQLFunction.LPAD:
            case ZetaSQLFunction.RPAD:
            case ZetaSQLFunction.LTRIM:
            case ZetaSQLFunction.RTRIM:
            case ZetaSQLFunction.TRIM:
            case ZetaSQLFunction.REGEXP_REPLACE:
            case ZetaSQLFunction.REGEXP_SUBSTR:
            case ZetaSQLFunction.REPEAT:
            case ZetaSQLFunction.REPLACE:
            case ZetaSQLFunction.SOUNDEX:
            case ZetaSQLFunction.SPACE:
            case ZetaSQLFunction.SUBSTRING:
            case ZetaSQLFunction.SUBSTR:
            case ZetaSQLFunction.TO_CHAR:
            case ZetaSQLFunction.TRANSLATE:
            case ZetaSQLFunction.DAYNAME:
            case ZetaSQLFunction.MONTHNAME:
            case ZetaSQLFunction.FORMATDATETIME:
            case ZetaSQLFunction.FROM_UNIXTIME:
            case ZetaSQLFunction.UUID:
            case ZetaSQLFunction.TRIM_SCALE:
            case ZetaSQLFunction.AES_ENCRYPT:
            case ZetaSQLFunction.AES_DECRYPT:
            case ZetaSQLFunction.GET_JSON_OBJECT:
                return BasicType.STRING_TYPE;
            case ZetaSQLFunction.ASCII:
            case ZetaSQLFunction.LOCATE:
            case ZetaSQLFunction.INSTR:
            case ZetaSQLFunction.POSITION:
            case ZetaSQLFunction.DAY_OF_MONTH:
            case ZetaSQLFunction.DAY_OF_WEEK:
            case ZetaSQLFunction.DAY_OF_YEAR:
            case ZetaSQLFunction.EXTRACT:
            case ZetaSQLFunction.HOUR:
            case ZetaSQLFunction.MINUTE:
            case ZetaSQLFunction.MONTH:
            case ZetaSQLFunction.QUARTER:
            case ZetaSQLFunction.SECOND:
            case ZetaSQLFunction.WEEK:
            case ZetaSQLFunction.YEAR:
            case ZetaSQLFunction.SIGN:
            case ZetaSQLFunction.VECTOR_DIMS:
                return BasicType.INT_TYPE;
            case ZetaSQLFunction.BIT_LENGTH:
            case ZetaSQLFunction.CHAR_LENGTH:
            case ZetaSQLFunction.LENGTH:
            case ZetaSQLFunction.OCTET_LENGTH:
            case ZetaSQLFunction.DATEDIFF:
            case ZetaSQLFunction.MURMUR64:
            case ZetaSQLFunction.UNIX_TIMESTAMP:
                return BasicType.LONG_TYPE;
            case ZetaSQLFunction.REGEXP_LIKE:
            case ZetaSQLFunction.IS_DATE:
                return BasicType.BOOLEAN_TYPE;
            case ZetaSQLFunction.ACOS:
            case ZetaSQLFunction.ASIN:
            case ZetaSQLFunction.ATAN:
            case ZetaSQLFunction.COS:
            case ZetaSQLFunction.COSH:
            case ZetaSQLFunction.COT:
            case ZetaSQLFunction.SIN:
            case ZetaSQLFunction.SINH:
            case ZetaSQLFunction.TAN:
            case ZetaSQLFunction.TANH:
            case ZetaSQLFunction.ATAN2:
            case ZetaSQLFunction.EXP:
            case ZetaSQLFunction.LN:
            case ZetaSQLFunction.LOG:
            case ZetaSQLFunction.LOG10:
            case ZetaSQLFunction.RADIANS:
            case ZetaSQLFunction.SQRT:
            case ZetaSQLFunction.PI:
            case ZetaSQLFunction.POWER:
            case ZetaSQLFunction.RAND:
            case ZetaSQLFunction.RANDOM:
            case ZetaSQLFunction.COSINE_DISTANCE:
            case ZetaSQLFunction.L1_DISTANCE:
            case ZetaSQLFunction.L2_DISTANCE:
            case ZetaSQLFunction.VECTOR_NORM:
            case ZetaSQLFunction.INNER_PRODUCT:
                return BasicType.DOUBLE_TYPE;
            case ZetaSQLFunction.ARRAY:
                return ArrayFunction.castArrayTypeMapping(function, inputRowType);
            case ZetaSQLFunction.MAP:
                return MapFunction.castMapTypeMapping(function, inputRowType);
            case ZetaSQLFunction.ARRAY_MAX:
            case ZetaSQLFunction.ARRAY_MIN:
                return ArrayFunction.getElementType(function, inputRowType);
            case ZetaSQLFunction.SPLIT:
                return ArrayType.STRING_ARRAY_TYPE;
            case ZetaSQLFunction.NOW:
                return LocalTimeType.LOCAL_DATE_TIME_TYPE;
            case ZetaSQLFunction.DATE_TRUNC:
                if (function.getParameters() != null
                        && function.getParameters().getExpressions() != null
                        && !function.getParameters().getExpressions().isEmpty()) {
                    SeaTunnelDataType<?> dateTruncArgType =
                            getExpressionType(function.getParameters().getExpressions().get(0));
                    if (LocalTimeType.LOCAL_DATE_TYPE.equals(dateTruncArgType)) {
                        return LocalTimeType.LOCAL_DATE_TYPE;
                    }
                }
                return LocalTimeType.LOCAL_DATE_TIME_TYPE;
            case ZetaSQLFunction.PARSEDATETIME:
            case ZetaSQLFunction.TO_DATE:
                {
                    Expression formatExpr = function.getParameters().getExpressions().get(1);
                    String format;
                    if (formatExpr instanceof StringValue) {
                        format = ((StringValue) formatExpr).getNotExcapedValue();
                    } else {
                        throw CommonError.unsupportedOperation(
                                function.getName(), "non-literal format parameter");
                    }

                    ZetaDateTimeFormat dateTimeFormat =
                            ZetaDateTimeFormat.fromPattern(format)
                                    .orElseThrow(
                                            () ->
                                                    CommonError.illegalArgument(
                                                            format, "unsupported datetime format"));

                    switch (dateTimeFormat.getType()) {
                        case DATETIME:
                            return LocalTimeType.LOCAL_DATE_TIME_TYPE;
                        case DATE:
                            return LocalTimeType.LOCAL_DATE_TYPE;
                        case TIME:
                            return LocalTimeType.LOCAL_TIME_TYPE;
                        default:
                            throw CommonError.illegalArgument(
                                    dateTimeFormat.getType().toString(),
                                    "unsupported datetime format type");
                    }
                }
                // These functions all return the type of their first argument. CEIL/FLOOR/TRUNC are
                // documented that way as well; declaring INT/DOUBLE for them would truncate BIGINT
                // and DECIMAL results.
            case ZetaSQLFunction.ABS:
            case ZetaSQLFunction.DATEADD:
            case ZetaSQLFunction.TIMESTAMPADD:
            case ZetaSQLFunction.ROUND:
            case ZetaSQLFunction.CEIL:
            case ZetaSQLFunction.CEILING:
            case ZetaSQLFunction.FLOOR:
            case ZetaSQLFunction.TRUNC:
            case ZetaSQLFunction.TRUNCATE:
            case ZetaSQLFunction.NULLIF:
                return getExpressionType(function.getParameters().getExpressions().get(0));
            case ZetaSQLFunction.IFNULL:
            case ZetaSQLFunction.COALESCE:
                List<Expression> expressions = getExpressions(function);

                for (Expression expr : expressions) {
                    SeaTunnelDataType<?> exprType = getExpressionType(expr);
                    if (!(expr instanceof NullValue) && !BasicType.VOID_TYPE.equals(exprType)) {
                        return exprType;
                    }
                }

                // If all parameters are null, return the type of the first parameter
                return getExpressionType(expressions.get(0));
            case ZetaSQLFunction.MULTI_IF:
                ExpressionList multiIfExpressionList = function.getParameters();
                if (multiIfExpressionList == null) {
                    throw new TransformException(
                            CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                            "MULTI_IF function requires parameters");
                }

                List<Expression> multiIfExpressions = multiIfExpressionList.getExpressions();
                if (multiIfExpressions == null || multiIfExpressions.isEmpty()) {
                    throw new TransformException(
                            CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                            "MULTI_IF function requires parameters");
                }

                if (multiIfExpressions.size() < 3 || multiIfExpressions.size() % 2 == 0) {
                    throw new TransformException(
                            CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                            String.format(
                                    "MULTI_IF function requires at least 3 arguments and an odd number of arguments"));
                }

                List<SeaTunnelDataType<?>> resultTypes = new ArrayList<>();
                for (int i = 1; i < multiIfExpressions.size() - 1; i += 2) {
                    resultTypes.add(getExpressionType(multiIfExpressions.get(i)));
                }
                resultTypes.add(
                        getExpressionType(multiIfExpressions.get(multiIfExpressions.size() - 1)));
                return getMaxType(resultTypes);
            case ZetaSQLFunction.IF:
                ExpressionList ifExpressionList = function.getParameters();
                if (ifExpressionList == null
                        || ifExpressionList.getExpressions() == null
                        || ifExpressionList.getExpressions().size() != 3) {
                    throw new TransformException(
                            CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                            String.format("IF function requires exactly 3 arguments"));
                }

                List<Expression> ifExpressions = ifExpressionList.getExpressions();
                return getIfCommonType(
                        getExpressionType(ifExpressions.get(1)),
                        getExpressionType(ifExpressions.get(2)));
            case ZetaSQLFunction.MOD:
                // Result has the same type as second argument
                return getExpressionType(function.getParameters().getExpressions().get(1));
                // Vector functions
            case ZetaSQLFunction.VECTOR_REDUCE:
            case ZetaSQLFunction.VECTOR_NORMALIZE:
                return VectorType.VECTOR_FLOAT_TYPE;
            default:
                for (ZetaUDF udf : udfList) {
                    if (udf.functionName().equalsIgnoreCase(function.getName())) {
                        List<SeaTunnelDataType<?>> argsType = new ArrayList<>();
                        ExpressionList expressionList = function.getParameters();
                        if (expressionList != null) {
                            expressions = expressionList.getExpressions();
                            if (expressions != null) {
                                for (Expression expression : expressions) {
                                    argsType.add(getExpressionType(expression));
                                }
                            }
                        }
                        return udf.resultType(argsType);
                    }
                }
                throw new TransformException(
                        CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                        String.format("Unsupported function: %s ", function.getName()));
        }
    }

    private static List<Expression> getExpressions(Function function) {
        ExpressionList<Expression> parameters =
                (ExpressionList<Expression>) function.getParameters();
        if (parameters == null) {
            throw new TransformException(
                    CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                    function.getName() + " function requires at least one parameter");
        }

        List<Expression> expressions = new ArrayList<>();
        if (parameters != null) {
            for (Expression expression : parameters) {
                expressions.add(expression);
            }
        }

        if (expressions.isEmpty()) {
            throw new TransformException(
                    CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                    function.getName() + " function requires at least one parameter");
        }
        return expressions;
    }

    private SeaTunnelDataType<?> getTimeKeyExprType(TimeKeyExpression timeKeyExpression) {
        switch (timeKeyExpression.getStringValue().toUpperCase(Locale.ROOT)) {
            case ZetaSQLFunction.CURRENT_DATE:
            case ZetaSQLFunction.CURRENT_DATE_P:
                return LocalTimeType.LOCAL_DATE_TYPE;
            case ZetaSQLFunction.CURRENT_TIME:
            case ZetaSQLFunction.CURRENT_TIME_P:
                return LocalTimeType.LOCAL_TIME_TYPE;
            case ZetaSQLFunction.CURRENT_TIMESTAMP:
            case ZetaSQLFunction.CURRENT_TIMESTAMP_P:
                return LocalTimeType.LOCAL_DATE_TIME_TYPE;
            default:
                throw new TransformException(
                        CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                        String.format(
                                "Unsupported TimeKey expression: %s ",
                                timeKeyExpression.getStringValue()));
        }
    }
}
