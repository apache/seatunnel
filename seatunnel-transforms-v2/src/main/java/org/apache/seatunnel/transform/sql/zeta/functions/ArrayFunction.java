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
package org.apache.seatunnel.transform.sql.zeta.functions;

import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.common.exception.CommonErrorCode;
import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.transform.exception.TransformException;
import org.apache.seatunnel.transform.sql.zeta.ZetaSQLEngine;

import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.Function;
import net.sf.jsqlparser.schema.Column;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class ArrayFunction {

    public static Object arrayMax(List<Object> args) {
        if (args == null || args.isEmpty()) {
            return null;
        }
        Object[] dataList = (Object[]) args.get(0);
        if (dataList == null || dataList.length == 0) {
            return null;
        }
        Object firstNonNullValue =
                Arrays.stream(dataList).filter(Objects::nonNull).findFirst().orElse(null);
        if (firstNonNullValue == null) {
            return null;
        }
        if (firstNonNullValue instanceof String) {
            return extremum(dataList, String.class, String::compareTo, true);
        } else if (firstNonNullValue instanceof Number) {
            return extremum(dataList, Number.class, numericComparator(dataList), true);
        }
        Map<String, String> params = new HashMap<>();
        params.put("identifier", "ArrayFunction");
        params.put("dataType", firstNonNullValue.getClass().getName());
        params.put("field", "ARRAY_MAX");
        throw new TransformException(CommonErrorCode.UNSUPPORTED_DATA_TYPE, params);
    }

    public static Object arrayMin(List<Object> args) {
        if (args == null || args.isEmpty()) {
            return null;
        }
        Object[] dataList = (Object[]) args.get(0);
        if (dataList == null || dataList.length == 0) {
            return null;
        }
        Object firstNonNullValue =
                Arrays.stream(dataList).filter(Objects::nonNull).findFirst().orElse(null);
        if (firstNonNullValue == null) {
            return null;
        }
        if (firstNonNullValue instanceof String) {
            return extremum(dataList, String.class, String::compareTo, false);
        } else if (firstNonNullValue instanceof Number) {
            return extremum(dataList, Number.class, numericComparator(dataList), false);
        }
        Map<String, String> params = new HashMap<>();
        params.put("identifier", "ArrayFunction");
        params.put("dataType", firstNonNullValue.getClass().getName());
        params.put("field", "ARRAY_MIN");
        throw new TransformException(CommonErrorCode.UNSUPPORTED_DATA_TYPE, params);
    }

    /** Select an original element, retaining the first element when values compare equally. */
    private static <T> T extremum(
            Object[] values, Class<T> type, Comparator<T> comparator, boolean maximum) {
        T result = null;
        for (Object value : values) {
            if (value == null) {
                continue;
            }
            T candidate = type.cast(value);
            if (result == null) {
                result = candidate;
            } else {
                int comparison = comparator.compare(candidate, result);
                if (maximum ? comparison > 0 : comparison < 0) {
                    result = candidate;
                }
            }
        }
        return result;
    }

    /**
     * Select one ordering for the whole array, ignoring nulls: exact long comparison for any mix of
     * Byte, Short, Integer and Long, exact decimal comparison when those types mix with BigDecimal,
     * and the existing double comparison if any Float, Double or other Number subtype (including
     * BigInteger) is present. Whole-array classification avoids mixing inconsistent pairwise
     * orders.
     */
    private static Comparator<Number> numericComparator(Object[] values) {
        boolean integral = true;
        for (Object value : values) {
            if (value == null) {
                continue;
            }
            boolean integralValue =
                    value instanceof Byte
                            || value instanceof Short
                            || value instanceof Integer
                            || value instanceof Long;
            if (!integralValue && !(value instanceof BigDecimal)) {
                return Comparator.comparingDouble(Number::doubleValue);
            }
            integral &= integralValue;
        }
        if (integral) {
            return Comparator.comparingLong(Number::longValue);
        }
        return (left, right) ->
                NumericFunction.toBigDecimal(left).compareTo(NumericFunction.toBigDecimal(right));
    }

    public static Object[] array(List<Object> args) {
        if (args == null || args.isEmpty()) {
            return new Object[0];
        }
        Class<?> arrayType = getDataClassType(args);
        Object[] result = (Object[]) java.lang.reflect.Array.newInstance(arrayType, args.size());
        for (int i = 0; i < args.size(); i++) {
            result[i] = convertToType(args.get(i), arrayType);
        }

        return result;
    }

    public static ArrayType castArrayTypeMapping(Function function, SeaTunnelRowType inputRowType) {
        List<Expression> expressions = CommonFunction.getExpressions(function);

        if (expressions.isEmpty()) {
            return ArrayType.STRING_ARRAY_TYPE;
        }

        SeaTunnelDataType<?> elementType = null;
        for (Expression expression : expressions) {
            SeaTunnelDataType<?> t = CommonFunction.resolveExpressionType(expression, inputRowType);
            elementType = CommonFunction.unifyCollectionType(elementType, t);
        }
        if (elementType == null) {
            elementType = BasicType.STRING_TYPE;
        }
        return createArrayType(elementType);
    }

    static ArrayType createArrayType(SeaTunnelDataType<?> elementType) {
        if (elementType == BasicType.VOID_TYPE) return ArrayType.STRING_ARRAY_TYPE;
        return ArrayType.of(elementType);
    }

    private static Class<?> getArrayType(Class<?> type1, Class<?> type2) {
        if (type1.isAssignableFrom(type2)) {
            return type1;
        }
        if (type2.isAssignableFrom(type1)) {
            return type2;
        }
        if (isNumericType(type1) && isNumericType(type2)) {
            return getNumericCommonType(type1, type2);
        }
        return String.class;
    }

    private static boolean isNumericType(Class<?> type) {
        return type == Byte.class
                || type == Short.class
                || type == Integer.class
                || type == Long.class
                || type == Float.class
                || type == Double.class;
    }

    private static Class<?> getNumericCommonType(Class<?> type1, Class<?> type2) {
        if (type1 == Double.class || type2 == Double.class) {
            return Double.class;
        }
        if (type1 == Float.class || type2 == Float.class) {
            return Float.class;
        }
        if (type1 == Long.class || type2 == Long.class) {
            return Long.class;
        }
        if (type1 == Integer.class || type2 == Integer.class) {
            return Integer.class;
        }
        if (type1 == Short.class || type2 == Short.class) {
            return Short.class;
        }
        return String.class;
    }

    private static Class<?> getDataClassType(List<Object> args) {
        Class<?> arrayType = null;
        for (Object obj : args) {
            if (obj == null) {
                continue;
            }
            if (arrayType == null) {
                arrayType = obj.getClass();
            } else {
                arrayType = getArrayType(arrayType, obj.getClass());
            }
        }
        return arrayType == null ? String.class : arrayType;
    }

    public static SeaTunnelDataType<?> getElementType(
            Function function, SeaTunnelRowType inputRowType) {
        List<Expression> expressions = CommonFunction.getExpressions(function);
        Expression argument = expressions.get(0);
        // Column#toString() keeps the table qualifier (t.`my-col`), while the input row type
        // stores the bare column name, so use Column#getColumnName() when the argument is a column.
        String columnName =
                argument instanceof Column
                        ? ((Column) argument).getColumnName()
                        : argument.toString();
        int columnIndex = inputRowType.indexOf(columnName, false);
        if (columnIndex == -1
                && columnName.startsWith(ZetaSQLEngine.ESCAPE_IDENTIFIER)
                && columnName.endsWith(ZetaSQLEngine.ESCAPE_IDENTIFIER)) {
            columnName = columnName.substring(1, columnName.length() - 1);
            columnIndex = inputRowType.indexOf(columnName, false);
        }
        if (columnIndex == -1) {
            throw CommonError.illegalArgument(
                    "column not found: " + argument, "derive ARRAY_MAX/ARRAY_MIN type");
        }
        ArrayType arrayType = (ArrayType) inputRowType.getFieldType(columnIndex);
        return arrayType.getElementType();
    }

    private static Object convertToType(Object obj, Class<?> targetType) {
        if (obj == null || targetType.isInstance(obj)) {
            return obj;
        }

        if (targetType == Double.class) {
            return ((Number) obj).doubleValue();
        }
        if (targetType == Float.class) {
            return ((Number) obj).floatValue();
        }
        if (targetType == Long.class) {
            return ((Number) obj).longValue();
        }
        if (targetType == Integer.class) {
            return ((Number) obj).intValue();
        }
        if (targetType == Short.class) {
            return ((Number) obj).shortValue();
        }
        if (targetType == Byte.class) {
            return ((Number) obj).byteValue();
        }
        if (targetType == String.class) {
            return obj.toString();
        }

        throw new SeaTunnelException("Cannot convert " + obj.getClass() + " to " + targetType);
    }
}
