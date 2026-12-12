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

package org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SqlType;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Stores one tracked table's typed output and the safe identifiers used for CT reads.
 *
 * <p>The original primary key is projected from CHANGETABLE even when the current row is gone.
 */
final class SqlServerCtTable implements Serializable {
    private static final long serialVersionUID = 1L;
    static final String VERSION = "SYS_CHANGE_VERSION";
    static final String CREATED = "SYS_CHANGE_CREATION_VERSION";
    static final String OPERATION = "SYS_CHANGE_OPERATION";
    static final String COLUMNS = "SYS_CHANGE_COLUMNS";
    static final String CONTEXT = "SYS_CHANGE_CONTEXT";
    static final Set<String> CT_FIELDS = Set.of(VERSION, CREATED, OPERATION, COLUMNS, CONTEXT);
    static final Set<SqlType> NUMERIC_KEYS =
            Set.of(
                    SqlType.TINYINT,
                    SqlType.SMALLINT,
                    SqlType.INT,
                    SqlType.BIGINT,
                    SqlType.DECIMAL,
                    SqlType.FLOAT,
                    SqlType.DOUBLE);

    final String schema;
    final String name;
    final int objectId;
    final long beginVersion;
    final long baseline;
    final String primaryKey;
    final String qualified;
    final int primaryIndex;
    final String columnFingerprint;
    final CatalogTable catalog;
    final String projection;

    SqlServerCtTable(
            String database,
            String schema,
            String name,
            int objectId,
            long beginVersion,
            long baseline,
            String primaryKey,
            List<Column> nativeColumns,
            String signature,
            boolean includeCurrent) {
        this.schema = schema;
        this.name = name;
        this.objectId = objectId;
        this.beginVersion = beginVersion;
        this.baseline = baseline;
        this.primaryKey = primaryKey;
        this.qualified = quote(schema) + "." + quote(name);
        this.columnFingerprint = signature;

        List<Column> output = new ArrayList<>(nativeColumns);
        output.add(physical(VERSION, BasicType.LONG_TYPE, 8L, false));
        output.add(physical(CREATED, BasicType.LONG_TYPE, 8L, true));
        output.add(physical(OPERATION, BasicType.STRING_TYPE, 1L, false));
        output.add(physical(COLUMNS, PrimitiveByteArrayType.INSTANCE, 4100L, true));
        output.add(physical(CONTEXT, PrimitiveByteArrayType.INSTANCE, 128L, true));
        TableSchema.Builder table = TableSchema.builder();
        output.forEach(table::column);
        table.primaryKey(PrimaryKey.of("PRIMARY", List.of(primaryKey)));
        catalog =
                CatalogTable.of(
                        TableIdentifier.of(SqlServerCtSourceOptions.NAME, database, schema, name),
                        table.build(),
                        Map.of(),
                        List.of(),
                        "");

        List<String> select =
                output.stream()
                        .map(Column::getName)
                        .map(
                                column -> {
                                    String alias =
                                            !includeCurrent
                                                            || CT_FIELDS.contains(column)
                                                            || primaryKey.equals(column)
                                                    ? "ct."
                                                    : "base.";
                                    return alias + quote(column);
                                })
                        .collect(Collectors.toList());
        projection = String.join(", ", select);
        primaryIndex = catalog.getSeaTunnelRowType().indexOf(primaryKey);
    }

    String tableId() {
        return catalog.getTablePath().toString();
    }

    static String quote(String identifier) {
        return "[" + identifier.replace("]", "]]") + "]";
    }

    private static PhysicalColumn physical(
            String name, SeaTunnelDataType<?> type, long length, boolean nullable) {
        return PhysicalColumn.of(name, type, length, nullable, null, "");
    }
}
