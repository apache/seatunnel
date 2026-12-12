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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql;

import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.converter.BasicTypeDefine;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.api.table.type.VectorType;
import org.apache.seatunnel.common.exception.CommonError;

/**
 * Interprets pgvector only for explicitly enabled PostgreSQL JDBC discovery and DDL.
 *
 * <p>Generic PostgreSQL, CDC and compatible-vendor conversion retain the established converter. All
 * non-vector rules delegate to that converter rather than duplicating its type mapping.
 */
public final class PostgresNativeVectorTypeConverter extends PostgresTypeConverter {

    private static final long serialVersionUID = 1L;

    /**
     * Native PostgreSQL type selected only by the JDBC opt-in, including qualified metadata names.
     * Keeping the feature constant here leaves the shared converter's published member set intact.
     */
    public static final String PG_VECTOR = "vector";

    public static final PostgresNativeVectorTypeConverter INSTANCE =
            new PostgresNativeVectorTypeConverter();

    /**
     * Retains vector dimensions and the native source type used by PostgreSQL-to-PostgreSQL DDL.
     * Invalid dimensions fail before preparing readers or creating target tables.
     */
    @Override
    public Column convert(BasicTypeDefine typeDefine) {
        if (!PG_VECTOR.equalsIgnoreCase(typeDefine.getDataType())) {
            return super.convert(typeDefine);
        }
        PhysicalColumn.PhysicalColumnBuilder builder =
                PhysicalColumn.builder()
                        .name(typeDefine.getName())
                        .sourceType(PG_VECTOR)
                        .dataType(VectorType.VECTOR_FLOAT_TYPE)
                        .nullable(typeDefine.isNullable())
                        .defaultValue(typeDefine.getDefaultValue())
                        .comment(typeDefine.getComment());
        if (typeDefine.getColumnType() != null
                && !PG_VECTOR.equalsIgnoreCase(typeDefine.getColumnType().trim())) {
            String columnType = typeDefine.getColumnType().trim();
            try {
                if (!columnType.startsWith(PG_VECTOR + "(") || !columnType.endsWith(")")) {
                    throw new NumberFormatException("Invalid vector type modifier");
                }
                int dimension =
                        Integer.parseInt(
                                columnType
                                        .substring(PG_VECTOR.length() + 1, columnType.length() - 1)
                                        .trim());
                if (dimension <= 0) {
                    throw new NumberFormatException("Vector dimension must be positive");
                }
                builder.scale(dimension);
                builder.sourceType(PG_VECTOR + "(" + dimension + ")");
            } catch (NumberFormatException e) {
                throw CommonError.convertToSeaTunnelTypeError(
                        identifier(), typeDefine.getColumnType(), typeDefine.getName());
            }
        }
        return builder.build();
    }

    /**
     * Generates vector DDL only on the opted-in PostgreSQL JDBC path. A missing dimension remains
     * unconstrained rather than inferring it from row data.
     */
    @Override
    public BasicTypeDefine reconvert(Column column) {
        if (column.getDataType().getSqlType() != SqlType.FLOAT_VECTOR) {
            return super.reconvert(column);
        }
        int dimension = column.getScale() != null && column.getScale() > 0 ? column.getScale() : 0;
        return BasicTypeDefine.builder()
                .name(column.getName())
                .nullable(column.isNullable())
                .comment(column.getComment())
                .defaultValue(column.getDefaultValue())
                .columnType(dimension > 0 ? PG_VECTOR + "(" + dimension + ")" : PG_VECTOR)
                .dataType(PG_VECTOR)
                .build();
    }
}
