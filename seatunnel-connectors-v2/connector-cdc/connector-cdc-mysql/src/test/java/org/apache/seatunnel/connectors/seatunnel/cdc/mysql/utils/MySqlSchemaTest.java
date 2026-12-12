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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.utils;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.CreateTableEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.schema.exception.SchemaEvolutionException;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.exception.CommonErrorCode;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.connectors.cdc.base.config.JdbcSourceTableConfig;
import org.apache.seatunnel.connectors.cdc.base.source.reader.IncrementalSourceRecordEmitter;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.IncrementalSplitState;
import org.apache.seatunnel.connectors.cdc.base.utils.CatalogTableUtils;
import org.apache.seatunnel.connectors.cdc.debezium.ConnectTableChangeSerializer;
import org.apache.seatunnel.connectors.cdc.debezium.row.SeaTunnelRowDebeziumDeserializeSchema;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfigFactory;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffsetFactory;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlDatabaseSchema;
import io.debezium.connector.mysql.MySqlOffsetContext;
import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.history.HistoryRecord;
import io.debezium.relational.history.TableChanges;
import lombok.Builder;
import lombok.Getter;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.mockito.Mockito.when;

public class MySqlSchemaTest {
    private static final String QUOTED_CHARACTER = "`";
    private static final TableId NO_PK = TableId.parse("db1.no_pk");

    /** Ensures source-controlled runtime identifiers cannot be propagated into downstream SQL. */
    @Test
    public void testRuntimeCatalogTableRejectsUnsafeIdentifier() {
        for (String name : Arrays.asList("unsafe-table", "unsafe`table", "unsafe;table")) {
            Table unsafeTable = runtimeTable(name, "INT");
            Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            MySqlCatalogTableUtils.toRuntimeCatalogTable(
                                    unsafeTable, connectorConfig()));
        }
    }

    /** Ensures legal MySQL identifiers that begin with a digit remain supported. */
    @Test
    public void testRuntimeCatalogTableAllowsDigitLeadingIdentifier() {
        CatalogTable table =
                MySqlCatalogTableUtils.toRuntimeCatalogTable(
                        runtimeTable("2024_orders", "INT"), connectorConfig());
        Assertions.assertEquals(TablePath.of("db1", "2024_orders"), table.getTablePath());
        Assertions.assertEquals(
                BasicType.INT_TYPE, table.getTableSchema().getColumn("id").getDataType());
    }

    /** Ensures all-numeric identifiers remain rejected because they require quoting in MySQL. */
    @Test
    public void testRuntimeCatalogTableRejectsAllNumericIdentifier() {
        Table numericTable = Table.editor().tableId(TableId.parse("db1.2024")).create();

        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> MySqlCatalogTableUtils.toRuntimeCatalogTable(numericTable, null));
    }

    /**
     * Real MySQL identifier/type conversion must reject only the offending runtime table, before
     * emitting its CREATE or data. A valid table must accept equivalent CREATE replay but reject a
     * different schema after DROP and re-CREATE.
     */
    @Test
    public void testRuntimeAdmissionUsesRealConverterBeforeEmittingEvents() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("database.include.list", "db1");
        MySqlSourceConfigFactory factory = sourceConfigFactory();
        factory.debeziumProperties(properties);
        MySqlSourceConfig sourceConfig = factory.create(0);
        MySqlConnectorConfig config = sourceConfig.getDbzConnectorConfig();
        CatalogTable oldTable =
                MySqlCatalogTableUtils.toRuntimeCatalogTable(
                        runtimeTable("old_table", "INT"), config);
        SeaTunnelRowDebeziumDeserializeSchema schema =
                SeaTunnelRowDebeziumDeserializeSchema.builder()
                        .setTables(new ArrayList<>(Collections.singletonList(oldTable)))
                        .setScanBinlogNewlyAddedTableEnabled(true)
                        .setRuntimeTableIdCatalogFirst(true)
                        .setTableChangeCatalogTableConverter(
                                change ->
                                        sourceConfig
                                                        .getTableFilters()
                                                        .dataCollectionFilter()
                                                        .isIncluded(change.getTable().id())
                                                ? MySqlCatalogTableUtils.toRuntimeCatalogTable(
                                                        change.getTable(), config)
                                                : null)
                        .build();
        List<SchemaChangeEvent> events = new ArrayList<>();
        List<SeaTunnelRow> rows = new ArrayList<>();
        Collector<SeaTunnelRow> collector =
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow row) {
                        rows.add(row);
                    }

                    @Override
                    public void collect(SchemaChangeEvent event) {
                        events.add(event);
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return this;
                    }
                };
        for (String name :
                Arrays.asList("unsafe`table", "unsafe;table", "2024", "unsupported_type")) {
            Table rejected =
                    runtimeTable(
                            name, name.equals("unsupported_type") ? "UNSUPPORTED_TYPE" : "INT");
            // A replayed rejection must not leave pending metadata or delayed CREATE events.
            schema.deserialize(runtimeCreateRecord(rejected), collector);
            schema.deserialize(runtimeCreateRecord(rejected), collector);
            schema.deserialize(runtimeRowRecord(name, 1), collector);
            Assertions.assertEquals(Collections.singletonList(oldTable), schema.getProducedType());
            Assertions.assertEquals(Collections.emptyList(), events);
            Assertions.assertEquals(Collections.emptyList(), rows);
        }
        schema.deserialize(
                runtimeCreateRecord(runtimeTable("excluded_db", "2024_orders", "INT")), collector);
        Assertions.assertEquals(Collections.singletonList(oldTable), schema.getProducedType());
        Assertions.assertTrue(events.isEmpty());

        schema.deserialize(runtimeCreateRecord(runtimeTable("old_table", "INT")), collector);
        schema.deserialize(runtimeRowRecord("old_table", 11), collector);
        Table admitted = runtimeTable("2024_orders", "INT");
        schema.deserialize(runtimeCreateRecord(admitted), collector);
        schema.deserialize(runtimeCreateRecord(admitted), collector);
        schema.deserialize(runtimeRowRecord("2024_orders", 22), collector);
        Assertions.assertEquals(1, events.size());
        Assertions.assertTrue(events.get(0) instanceof CreateTableEvent);
        Assertions.assertEquals(TablePath.of("db1", "2024_orders"), events.get(0).tablePath());
        Assertions.assertEquals(2, rows.size());
        Assertions.assertEquals("db1.old_table", rows.get(0).getTableId());
        Assertions.assertEquals(11, rows.get(0).getField(0));
        Assertions.assertEquals("db1.2024_orders", rows.get(1).getTableId());
        Assertions.assertEquals(22, rows.get(1).getField(0));

        schema.deserialize(runtimeTableChangeRecord(admitted, true), collector);
        Map<TableId, byte[]> historyBeforeRecreate = schema.getHistoryTableChanges();
        Table recreated =
                Table.editor()
                        .tableId(admitted.id())
                        .addColumns(admitted.columns().toArray(new Column[0]))
                        .addColumns(
                                Column.editor()
                                        .name("amount")
                                        .jdbcType(Types.INTEGER)
                                        .type("INT")
                                        .create())
                        .setPrimaryKeyNames(admitted.primaryKeyColumnNames())
                        .create();
        BinlogOffset previousOffset = new BinlogOffset("mysql-bin.000001", 100L);
        IncrementalSplitState splitState =
                new IncrementalSplitState(
                        new IncrementalSplit(
                                "binlog",
                                Collections.singletonList(admitted.id()),
                                previousOffset,
                                BinlogOffset.NO_STOPPING_OFFSET,
                                Collections.emptyList()));
        SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
        Mockito.when(context.getMetricsContext()).thenReturn(Mockito.mock(MetricsContext.class));
        IncrementalSourceRecordEmitter<SeaTunnelRow> emitter =
                new IncrementalSourceRecordEmitter<>(
                        schema, new BinlogOffsetFactory(factory, null), context);
        SchemaEvolutionException failure =
                Assertions.assertThrows(
                        SchemaEvolutionException.class,
                        () ->
                                emitter.emitRecord(
                                        new SourceRecords(
                                                Collections.singletonList(
                                                        runtimeCreateRecord(recreated))),
                                        collector,
                                        splitState));
        Assertions.assertTrue(failure.getMessage().contains("db1.2024_orders"));
        Assertions.assertEquals(previousOffset, splitState.toSourceSplit().getStartupOffset());
        Assertions.assertEquals(historyBeforeRecreate, schema.getHistoryTableChanges());
        Assertions.assertEquals(1, events.size());
        Assertions.assertEquals(2, rows.size());
        Assertions.assertArrayEquals(
                new String[] {"id"},
                schema.getProducedType().get(1).getTableSchema().getFieldNames());
    }

    /**
     * The ordinary converter must still fail on unsupported types; only runtime admission may skip.
     */
    @Test
    public void testUnsupportedRuntimeTypeIsClassifiedWithoutMaskingOtherFailures() {
        Table unsupported = runtimeTable("new_table", "UNSUPPORTED_TYPE");
        SeaTunnelRuntimeException cause =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () ->
                                MySqlCatalogTableUtils.toCatalogTable(
                                        unsupported, connectorConfig()));
        Assertions.assertEquals(
                CommonErrorCode.CONVERT_TO_SEATUNNEL_TYPE_ERROR_SIMPLE,
                cause.getSeaTunnelErrorCode());
        IllegalArgumentException rejected =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                MySqlCatalogTableUtils.toRuntimeCatalogTable(
                                        unsupported, connectorConfig()));
        Assertions.assertEquals(
                cause.getSeaTunnelErrorCode(),
                ((SeaTunnelRuntimeException) rejected.getCause()).getSeaTunnelErrorCode());
        Assertions.assertThrows(
                NullPointerException.class,
                () ->
                        MySqlCatalogTableUtils.toRuntimeCatalogTable(
                                runtimeTable("valid", "INT"), null));
    }

    private static MySqlConnectorConfig connectorConfig() {
        return sourceConfigFactory().create(0).getDbzConnectorConfig();
    }

    private static MySqlSourceConfigFactory sourceConfigFactory() {
        MySqlSourceConfigFactory factory = new MySqlSourceConfigFactory();
        factory.hostname("localhost");
        factory.username("test");
        factory.password("test");
        return factory;
    }

    private static Table runtimeTable(String name, String type) {
        return runtimeTable("db1", name, type);
    }

    private static Table runtimeTable(String catalog, String name, String type) {
        return Table.editor()
                .tableId(new TableId(catalog, null, name))
                .addColumns(Column.editor().name("id").jdbcType(Types.INTEGER).type(type).create())
                .setPrimaryKeyNames(Collections.singletonList("id"))
                .create();
    }

    private static SourceRecord runtimeCreateRecord(Table table) {
        return runtimeTableChangeRecord(table, false);
    }

    private static SourceRecord runtimeTableChangeRecord(Table table, boolean drop) {
        TableChanges changes = new TableChanges();
        if (drop) {
            changes.drop(table);
        } else {
            changes.create(table);
        }
        List<Struct> structs = new ConnectTableChangeSerializer().serialize(changes);
        Schema valueSchema =
                SchemaBuilder.struct()
                        .name("io.debezium.connector.mysql.SchemaChangeValue")
                        .field(HistoryRecord.Fields.DDL_STATEMENTS, Schema.STRING_SCHEMA)
                        .field(
                                HistoryRecord.Fields.TABLE_CHANGES,
                                SchemaBuilder.array(structs.get(0).schema()).build())
                        .build();
        Struct value =
                new Struct(valueSchema)
                        .put(
                                HistoryRecord.Fields.DDL_STATEMENTS,
                                drop
                                        ? "DROP TABLE runtime_table"
                                        : "CREATE TABLE runtime_table (id INT)")
                        .put(HistoryRecord.Fields.TABLE_CHANGES, structs);
        return new SourceRecord(
                Collections.emptyMap(),
                new BinlogOffset("mysql-bin.000001", 200L).getOffset(),
                "mysql-schema-changes",
                SchemaBuilder.struct().name("io.debezium.connector.mysql.SchemaChangeKey").build(),
                null,
                valueSchema,
                value);
    }

    private static SourceRecord runtimeRowRecord(String name, int id) {
        Schema rowSchema = SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();
        Schema sourceSchema =
                SchemaBuilder.struct()
                        .field("db", Schema.STRING_SCHEMA)
                        .field("table", Schema.STRING_SCHEMA)
                        .build();
        Schema valueSchema =
                SchemaBuilder.struct()
                        .name("mysql.db1.runtime.Envelope")
                        .field("op", Schema.STRING_SCHEMA)
                        .field("source", sourceSchema)
                        .field("after", rowSchema)
                        .build();
        Struct value =
                new Struct(valueSchema)
                        .put("op", "c")
                        .put("source", new Struct(sourceSchema).put("db", "db1").put("table", name))
                        .put("after", new Struct(rowSchema).put("id", id));
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.emptyMap(),
                "mysql.db1." + name,
                null,
                null,
                valueSchema,
                value);
    }

    @Test
    public void testReadSchemaFallbackDescTable() {
        MySqlSourceConfigFactory factory = new MySqlSourceConfigFactory();
        factory.hostname("localhost");
        factory.username("test");
        factory.password("test");
        MySqlSourceConfig sourceConfig = factory.create(0);

        TableId tableId = TableId.parse("db1.table1");
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of(
                                "test", TablePath.of(tableId.catalog(), tableId.table())),
                        TableSchema.builder()
                                .columns(
                                        Arrays.asList(
                                                PhysicalColumn.builder()
                                                        .name("id")
                                                        .dataType(BasicType.LONG_TYPE)
                                                        .build(),
                                                PhysicalColumn.builder()
                                                        .name("name")
                                                        .dataType(BasicType.STRING_TYPE)
                                                        .build(),
                                                PhysicalColumn.builder()
                                                        .name("ts")
                                                        .dataType(
                                                                LocalTimeType.LOCAL_DATE_TIME_TYPE)
                                                        .build()))
                                .primaryKey(PrimaryKey.of("pk1", Arrays.asList("id")))
                                .build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        null);
        String createTableSQL =
                "CREATE TABLE `test` (\n"
                        + "    `id` int NOT NULL,\n"
                        + "    `name` varchar(20) NOT NULL,\n"
                        + "    `ts` datetime DEFAULT NULL,\n"
                        + "    PRIMARY KEY (`id`),\n"
                        + "    KEY `ts_k` ((date_format(`ts`,_utf8mb4'%Y-%m-%d')))\n"
                        + ")";
        Iterator<DescTableField> descFieldIs =
                Arrays.asList(
                                DescTableField.builder()
                                        .field("id")
                                        .type("bigint")
                                        .nullValue("NO")
                                        .key("PRI")
                                        .build(),
                                DescTableField.builder()
                                        .field("name")
                                        .type("varchar(20)")
                                        .nullValue("NO")
                                        .key("UNI")
                                        .build(),
                                DescTableField.builder()
                                        .field("ts")
                                        .type("datetime")
                                        .nullValue("YES")
                                        .build())
                        .iterator();

        Map<TableId, CatalogTable> tableMap = Collections.singletonMap(tableId, catalogTable);
        MySqlSchema schema = new MySqlSchema(sourceConfig, false, tableMap);
        MockJdbcConnection mockJdbcConnection = new MockJdbcConnection(createTableSQL, descFieldIs);
        // check data
        TableChanges.TableChange tableChange = schema.getTableSchema(mockJdbcConnection, tableId);
        Assertions.assertEquals(TableId.parse("db1.test"), tableChange.getId());
        Assertions.assertEquals(TableChanges.TableChangeType.CREATE, tableChange.getType());
        Table actualTable = tableChange.getTable();
        Assertions.assertEquals(Arrays.asList("id"), actualTable.primaryKeyColumnNames());
        Assertions.assertEquals("INT", actualTable.columnWithName("id").typeName());
        Assertions.assertEquals("VARCHAR", actualTable.columnWithName("name").typeName());
        Assertions.assertEquals("DATETIME", actualTable.columnWithName("ts").typeName());
        Assertions.assertSame(
                actualTable, CatalogTableUtils.mergeCatalogTableConfig(actualTable, null));

        CatalogTable dynamicCatalogTable =
                MySqlCatalogTableUtils.toCatalogTable(
                        actualTable, sourceConfig.getDbzConnectorConfig());
        Assertions.assertEquals(TablePath.of("db1", "test"), dynamicCatalogTable.getTablePath());
        Assertions.assertEquals(
                Arrays.asList("id"),
                dynamicCatalogTable.getTableSchema().getPrimaryKey().getColumnNames());

        // check data
        TableChanges.TableChange tableChangeByDesc =
                schema.readTableSchemaByDesc(mockJdbcConnection, tableId);
        Assertions.assertEquals(tableId, tableChangeByDesc.getId());
        Assertions.assertEquals(TableChanges.TableChangeType.CREATE, tableChangeByDesc.getType());
        Table table = tableChangeByDesc.getTable();
        Assertions.assertEquals(Arrays.asList("id"), table.primaryKeyColumnNames());
        Assertions.assertEquals("BIGINT", table.columnWithName("id").typeName());
        Assertions.assertEquals("VARCHAR", table.columnWithName("name").typeName());
        Assertions.assertEquals("DATETIME", table.columnWithName("ts").typeName());
    }

    @Test
    public void testNullableUniqueKeyColumnStaysOptionalWithoutPrimaryKey() {
        Table table =
                parseTable(
                        "CREATE TABLE `no_pk` (\n"
                                + "    `id` int NOT NULL,\n"
                                + "    `code` int DEFAULT NULL,\n"
                                + "    UNIQUE KEY `uk_code` (`code`)\n"
                                + ")",
                        column("id", false),
                        column("code", true));

        // Debezium promotes the unique key to the primary key and marks `code` NOT NULL
        Assertions.assertEquals(Arrays.asList("code"), table.primaryKeyColumnNames());
        Assertions.assertTrue(table.columnWithName("code").isOptional());
        Assertions.assertFalse(table.columnWithName("id").isOptional());
    }

    @Test
    public void testNullableColumnOfCompositeUniqueKeyStaysOptional() {
        Table table =
                parseTable(
                        "CREATE TABLE `no_pk` (\n"
                                + "    `id` int NOT NULL,\n"
                                + "    `a` int NOT NULL,\n"
                                + "    `b` int DEFAULT NULL,\n"
                                + "    UNIQUE KEY `uk_ab` (`a`, `b`)\n"
                                + ")",
                        column("id", false),
                        column("a", false),
                        column("b", true));

        Assertions.assertFalse(table.columnWithName("a").isOptional());
        Assertions.assertTrue(table.columnWithName("b").isOptional());
    }

    @Test
    public void testNullableColumnConfiguredAsPrimaryKeyEmitsNull() {
        // table-names-config: primaryKeys = ["code"], marks the catalog column NOT NULL
        JdbcSourceTableConfig config = new JdbcSourceTableConfig();
        config.setTable("db1.no_pk");
        config.setPrimaryKeys(Collections.singletonList("code"));
        CatalogTable catalogTable =
                CatalogTableUtils.mergeCatalogTableConfig(
                        catalogTable(column("id", false), column("code", true)), config);
        Table table =
                parseTable(
                        "CREATE TABLE `no_pk` (\n"
                                + "    `id` int NOT NULL,\n"
                                + "    `code` int DEFAULT NULL,\n"
                                + "    UNIQUE KEY `uk_code` (`code`)\n"
                                + ")",
                        catalogTable);

        Assertions.assertEquals(Arrays.asList("code"), table.primaryKeyColumnNames());
        Assertions.assertTrue(table.columnWithName("code").isOptional());
        MySqlDatabaseSchema schema = createDatabaseSchema();
        schema.refresh(table);
        Struct value = schema.schemaFor(NO_PK).valueFromColumnData(new Object[] {2, null});
        Assertions.assertNull(value.get("code"));
    }

    @Test
    public void testNullableUniqueKeyColumnStaysOptionalInStreamingDdl() {
        MySqlDatabaseSchema schema = createDatabaseSchema();
        parseStreamingDdl(
                schema,
                "CREATE TABLE t1 (id int NOT NULL, code int DEFAULT NULL, name varchar(10))");
        parseStreamingDdl(schema, "ALTER TABLE t1 ADD UNIQUE KEY uk_code (code)");
        Table altered = schema.tableFor(TableId.parse("db1.t1"));
        Assertions.assertEquals(Arrays.asList("code"), altered.primaryKeyColumnNames());
        Assertions.assertTrue(altered.columnWithName("code").isOptional());

        parseStreamingDdl(
                schema,
                "CREATE TABLE t2 (id int NOT NULL, code int DEFAULT NULL, name varchar(10))");
        parseStreamingDdl(schema, "CREATE UNIQUE INDEX uk_code ON t2 (code)");
        Table indexed = schema.tableFor(TableId.parse("db1.t2"));
        Assertions.assertEquals(Arrays.asList("code"), indexed.primaryKeyColumnNames());
        Assertions.assertTrue(indexed.columnWithName("code").isOptional());
    }

    @Test
    public void testRealPrimaryKeyColumnIsNotOptionalInStreamingDdl() {
        MySqlDatabaseSchema schema = createDatabaseSchema();
        parseStreamingDdl(schema, "CREATE TABLE t1 (id int, name varchar(10), PRIMARY KEY (id))");
        Assertions.assertFalse(
                schema.tableFor(TableId.parse("db1.t1")).columnWithName("id").isOptional());

        parseStreamingDdl(schema, "CREATE TABLE t2 (id int, name varchar(10))");
        parseStreamingDdl(schema, "ALTER TABLE t2 ADD PRIMARY KEY (id)");
        Assertions.assertFalse(
                schema.tableFor(TableId.parse("db1.t2")).columnWithName("id").isOptional());
    }

    private static MySqlDatabaseSchema createDatabaseSchema() {
        return MySqlConnectionUtils.createMySqlDatabaseSchema(streamingConfig(), false);
    }

    private static void parseStreamingDdl(MySqlDatabaseSchema schema, String ddl) {
        MySqlConnectorConfig config = streamingConfig();
        schema.parseStreamingDdl(
                new MySqlPartition(config.getLogicalName()),
                ddl,
                "db1",
                MySqlOffsetContext.initial(config),
                Instant.now());
    }

    private static MySqlConnectorConfig streamingConfig() {
        MySqlSourceConfigFactory factory = new MySqlSourceConfigFactory();
        factory.hostname("localhost");
        factory.username("test");
        factory.password("test");
        return factory.create(0).getDbzConnectorConfig();
    }

    private static Table parseTable(String createTableSql, PhysicalColumn... columns) {
        return parseTable(createTableSql, catalogTable(columns));
    }

    private static Table parseTable(String createTableSql, CatalogTable catalogTable) {
        MySqlSourceConfigFactory factory = new MySqlSourceConfigFactory();
        factory.hostname("localhost");
        factory.username("test");
        factory.password("test");
        MySqlSchema schema =
                new MySqlSchema(
                        factory.create(0), false, Collections.singletonMap(NO_PK, catalogTable));
        return schema.getTableSchema(
                        new MockJdbcConnection(
                                createTableSql, Collections.<DescTableField>emptyIterator()),
                        NO_PK)
                .getTable();
    }

    private static CatalogTable catalogTable(PhysicalColumn... columns) {
        return CatalogTable.of(
                TableIdentifier.of("test", TablePath.of(NO_PK.catalog(), NO_PK.table())),
                TableSchema.builder().columns(Arrays.asList(columns)).build(),
                Collections.emptyMap(),
                Collections.emptyList(),
                null);
    }

    private static PhysicalColumn column(String name, boolean nullable) {
        return PhysicalColumn.builder()
                .name(name)
                .dataType(BasicType.INT_TYPE)
                .nullable(nullable)
                .build();
    }

    private static class MockJdbcConnection extends JdbcConnection {
        private String showCreateTableSQL;
        private Iterator<DescTableField> fields;

        public MockJdbcConnection(String showCreateTableSQL, Iterator<DescTableField> fields) {
            super(
                    JdbcConfiguration.adapt(Configuration.from(Collections.emptyMap())),
                    config -> null,
                    QUOTED_CHARACTER,
                    QUOTED_CHARACTER);
            this.showCreateTableSQL = showCreateTableSQL;
            this.fields = fields;
        }

        public JdbcConnection query(String query, ResultSetConsumer resultConsumer)
                throws SQLException {
            if (query.startsWith("SHOW CREATE TABLE ")) {
                ResultSet resultSet = Mockito.mock(ResultSet.class);
                when(resultSet.next()).thenReturn(true);
                when(resultSet.getString(2)).thenReturn(showCreateTableSQL);

                resultConsumer.accept(resultSet);
            } else if (query.startsWith("DESC ")) {
                ResultSet resultSet = Mockito.mock(ResultSet.class);
                when(resultSet.next())
                        .thenAnswer(
                                invocation -> {
                                    if (!fields.hasNext()) {
                                        return false;
                                    }
                                    DescTableField row = fields.next();
                                    when(resultSet.getString("Field")).thenReturn(row.getField());
                                    when(resultSet.getString("Type")).thenReturn(row.getType());
                                    when(resultSet.getString("Null"))
                                            .thenReturn(row.getNullValue());
                                    when(resultSet.getString("Key")).thenReturn(row.getKey());
                                    when(resultSet.getString("Default"))
                                            .thenReturn(row.getDefaultValue());
                                    when(resultSet.getString("Extra")).thenReturn(row.getExtra());
                                    return true;
                                });
                resultConsumer.accept(resultSet);
            }
            return this;
        }
    }

    @Getter
    @Builder
    private static class DescTableField {
        private String field;
        private String type;
        private String nullValue;
        private String key;
        private String defaultValue;
        private String extra;
    }
}
