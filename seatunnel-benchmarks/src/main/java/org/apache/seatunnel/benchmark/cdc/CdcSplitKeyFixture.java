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

package org.apache.seatunnel.benchmark.cdc;

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import io.debezium.connector.AbstractSourceInfo;
import io.debezium.data.Envelope;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.util.SchemaNameAdjuster;

import java.sql.Types;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Inputs of the CDC split range check benchmark.
 *
 * <p>Everything here mirrors what the incremental fetcher holds while a table switches from
 * snapshot to incremental reading: the Debezium table of the source, the change record key of that
 * table, the resolved split key field name and the bounds of a finished snapshot split.
 */
public class CdcSplitKeyFixture {

    private static final String DATABASE = "inventory";
    private static final String TABLE = "orders";
    private static final String SPLIT_KEY_COLUMN = "id";

    private final TableId tableId = new TableId(DATABASE, null, TABLE);
    private final Table table;
    private final SchemaNameAdjuster nameAdjuster = SchemaNameAdjuster.create();
    private final SourceRecord record;
    private final Object[] splitKeyStart;
    private final Object[] splitKeyEnd;

    public CdcSplitKeyFixture(int columns) {
        this.table = buildTable(columns);
        this.record = buildRecord();
        this.splitKeyStart = new Object[] {100L};
        this.splitKeyEnd = new Object[] {900L};
    }

    public Table getTable() {
        return table;
    }

    public SchemaNameAdjuster getNameAdjuster() {
        return nameAdjuster;
    }

    public SourceRecord getRecord() {
        return record;
    }

    public Object[] getSplitKeyStart() {
        return splitKeyStart;
    }

    public Object[] getSplitKeyEnd() {
        return splitKeyEnd;
    }

    public TableId getTableId() {
        return tableId;
    }

    public String getSplitKeyColumn() {
        return SPLIT_KEY_COLUMN;
    }

    /**
     * Collects the primary key columns of the table. This is the first step of the split key type
     * resolution that the fetcher ran for every record.
     */
    public List<Column> resolvePrimaryKeyColumns() {
        return table.primaryKeyColumns();
    }

    /**
     * Builds the split key type of the table. This is the allocation that closes the split key type
     * resolution of the fetcher, the returned type is the same one the MySQL dialect produces for a
     * {@code BIGINT} primary key.
     */
    public SeaTunnelRowType buildSplitKeyType() {
        return new SeaTunnelRowType(
                new String[] {SPLIT_KEY_COLUMN}, new SeaTunnelDataType<?>[] {BasicType.LONG_TYPE});
    }

    /**
     * Baseline copy of the split range check as it was implemented before the allocation-free
     * rewrite. It is kept here so one JMH run can report the previous and the current cost of the
     * same decision. The split key of this fixture is a {@code BIGINT}, so the comparison is the
     * one the production helper performs for that type.
     */
    public static boolean baselineSplitKeyRangeContains(
            Object[] key, Object[] splitKeyStart, Object[] splitKeyEnd) {
        if (splitKeyStart == null && splitKeyEnd == null) {
            return true;
        }
        if (splitKeyStart == null) {
            int[] upperBoundRes = new int[key.length];
            for (int i = 0; i < key.length; i++) {
                upperBoundRes[i] = compare(key[i], splitKeyEnd[i]);
            }
            return Arrays.stream(upperBoundRes).anyMatch(value -> value < 0)
                    && Arrays.stream(upperBoundRes).allMatch(value -> value <= 0);
        } else if (splitKeyEnd == null) {
            int[] lowerBoundRes = new int[key.length];
            for (int i = 0; i < key.length; i++) {
                lowerBoundRes[i] = compare(key[i], splitKeyStart[i]);
            }
            return Arrays.stream(lowerBoundRes).allMatch(value -> value >= 0);
        } else {
            int[] lowerBoundRes = new int[key.length];
            int[] upperBoundRes = new int[key.length];
            for (int i = 0; i < key.length; i++) {
                lowerBoundRes[i] = compare(key[i], splitKeyStart[i]);
                upperBoundRes[i] = compare(key[i], splitKeyEnd[i]);
            }
            return Arrays.stream(lowerBoundRes).anyMatch(value -> value >= 0)
                    && Arrays.stream(upperBoundRes).anyMatch(value -> value < 0)
                    && Arrays.stream(upperBoundRes).allMatch(value -> value <= 0);
        }
    }

    private static int compare(Object left, Object right) {
        return ((Long) left).compareTo((Long) right);
    }

    private Table buildTable(int columns) {
        io.debezium.relational.TableEditor editor =
                Table.editor()
                        .tableId(tableId)
                        .addColumn(
                                Column.editor()
                                        .name(SPLIT_KEY_COLUMN)
                                        .type("BIGINT")
                                        .jdbcType(Types.BIGINT)
                                        .optional(false)
                                        .create());
        for (int i = 1; i < columns; i++) {
            editor.addColumn(
                    Column.editor()
                            .name("column_" + i)
                            .type("VARCHAR")
                            .jdbcType(Types.VARCHAR)
                            .optional(true)
                            .create());
        }
        return editor.setPrimaryKeyNames(SPLIT_KEY_COLUMN).create();
    }

    private SourceRecord buildRecord() {
        Schema keySchema =
                SchemaBuilder.struct()
                        .name("benchmark.Key")
                        .field("id", Schema.INT64_SCHEMA)
                        .build();
        Struct key = new Struct(keySchema).put("id", 500L);
        Schema sourceSchema =
                SchemaBuilder.struct()
                        .name("io.debezium.connector.mysql.Source")
                        .field(AbstractSourceInfo.DATABASE_NAME_KEY, Schema.STRING_SCHEMA)
                        .field(AbstractSourceInfo.TABLE_NAME_KEY, Schema.STRING_SCHEMA)
                        .build();
        Struct source =
                new Struct(sourceSchema)
                        .put(AbstractSourceInfo.DATABASE_NAME_KEY, DATABASE)
                        .put(AbstractSourceInfo.TABLE_NAME_KEY, TABLE);
        Schema valueSchema =
                SchemaBuilder.struct()
                        .name("benchmark.Envelope")
                        .field(Envelope.FieldName.SOURCE, sourceSchema)
                        .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                        .build();
        Struct value =
                new Struct(valueSchema)
                        .put(Envelope.FieldName.SOURCE, source)
                        .put(Envelope.FieldName.OPERATION, "u");
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.emptyMap(),
                DATABASE + "." + TABLE,
                keySchema,
                key,
                valueSchema,
                value);
    }
}
