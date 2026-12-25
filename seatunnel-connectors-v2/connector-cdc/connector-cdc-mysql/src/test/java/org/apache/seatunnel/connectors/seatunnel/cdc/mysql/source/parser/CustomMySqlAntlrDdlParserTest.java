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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.parser;

import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableChangeColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableCommentEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableModifyColumnEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfigFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import io.debezium.antlr.AntlrDdlParserListener;
import io.debezium.connector.mysql.antlr.MySqlAntlrDdlParser;
import io.debezium.ddl.parser.mysql.generated.MySqlParserBaseListener;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import io.debezium.text.ParsingException;

import java.sql.Types;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

public class CustomMySqlAntlrDdlParserTest {

    /**
     * Verifies that one parser instance can follow the current database across multiple same-name
     * tables. Multi-database CDC jobs reuse the resolver, so the parser must not pin later DDL
     * events to the first table it saw.
     */
    @Test
    public void testParseQualifiedTableIdUsesCurrentDatabaseForSameNameTables() {
        MySqlSourceConfigFactory factory = new MySqlSourceConfigFactory();
        factory.hostname("localhost");
        factory.username("test");
        factory.password("test");
        MySqlSourceConfig sourceConfig = factory.create(0);

        CustomMySqlAntlrDdlParser parser =
                new CustomMySqlAntlrDdlParser(sourceConfig.getDbzConnectorConfig());

        parser.setCurrentDatabase("multi_schema_shop_a");
        parser.parse(
                "ALTER TABLE products ADD COLUMN add_column1 VARCHAR(64) NOT NULL DEFAULT 'db-a'",
                new Tables());
        List<AlterTableColumnEvent> firstDatabaseEvents = parser.getAndClearParsedColumnEvents();
        Assertions.assertEquals(1, firstDatabaseEvents.size());
        Assertions.assertEquals(
                "multi_schema_shop_a",
                firstDatabaseEvents.get(0).getTableIdentifier().getDatabaseName());
        Assertions.assertEquals(
                "products", firstDatabaseEvents.get(0).getTablePath().getTableName());

        parser.setCurrentDatabase("multi_schema_shop_b");
        parser.parse(
                "ALTER TABLE products ADD COLUMN add_column2 INT NOT NULL DEFAULT 1", new Tables());
        List<AlterTableColumnEvent> secondDatabaseEvents = parser.getAndClearParsedColumnEvents();
        Assertions.assertEquals(1, secondDatabaseEvents.size());
        Assertions.assertEquals(
                "multi_schema_shop_b",
                secondDatabaseEvents.get(0).getTableIdentifier().getDatabaseName());
        Assertions.assertEquals(
                "products", secondDatabaseEvents.get(0).getTablePath().getTableName());
    }

    /**
     * The Debezium 1.9.8 grammar has no VECTOR token, so without the lexer retyping these
     * statements fail to parse. Comments between VECTOR and its dimension or attributes are valid
     * MySQL and must be skipped the way the grammar skips them. Names that only spell "vector" must
     * stay names, or valid DDL on non-vector tables would break. CREATE is checked through the base
     * parser, whose listener populates table metadata; the custom parser only handles ALTER.
     */
    @Test
    void testParseVectorColumnTypeWithoutCapturingVectorNames() {
        MySqlAntlrDdlParser parser = new MySqlAntlrDdlParser();
        parser.setCurrentDatabase("test_db");
        Tables tables = new Tables();

        parser.parse(
                "CREATE TABLE vector (id INT PRIMARY KEY, vector VECTOR /* dimension */ (3) NOT NULL,"
                        + " f_bare VECTOR -- no dimension\n DEFAULT NULL,"
                        + " `f_quoted` vector(8) COMMENT 'c')",
                tables);
        Table vectorTable = tables.forTable(new TableId("test_db", null, "vector"));
        Assertions.assertEquals("VECTOR", vectorTable.columnWithName("vector").typeName());
        Assertions.assertEquals(Types.VARBINARY, vectorTable.columnWithName("vector").jdbcType());
        Assertions.assertEquals(3, vectorTable.columnWithName("vector").length());
        Assertions.assertEquals("VECTOR", vectorTable.columnWithName("f_bare").typeName());
        Assertions.assertEquals(8, vectorTable.columnWithName("f_quoted").length());

        parser.parse("CREATE TABLE names (vector INT, name VARCHAR(8), KEY vector (name))", tables);
        Assertions.assertEquals(
                "INT",
                tables.forTable(new TableId("test_db", null, "names"))
                        .columnWithName("vector")
                        .typeName());

        // Valid DDL on any MySQL version that uses vector only as a name, in expressions and
        // after clause keywords, must keep parsing and keep the column an INT.
        parser.parse("ALTER TABLE names ADD COLUMN doubled INT AS (vector * 2)", tables);
        parser.parse("ALTER TABLE names ADD CONSTRAINT ck CHECK (vector > 0)", tables);
        parser.parse("ALTER TABLE names ORDER BY vector", tables);
        parser.parse("CREATE DATABASE vector", tables);
        Table namesTable = tables.forTable(new TableId("test_db", null, "names"));
        Assertions.assertEquals("INT", namesTable.columnWithName("vector").typeName());
        Assertions.assertEquals("INT", namesTable.columnWithName("doubled").typeName());
        parser.parse("ALTER TABLE names ADD COLUMN extra INT, DROP vector", tables);
        namesTable = tables.forTable(new TableId("test_db", null, "names"));
        Assertions.assertNull(namesTable.columnWithName("vector"));
        Assertions.assertEquals("INT", namesTable.columnWithName("extra").typeName());

        parser.parse("CREATE TABLE quoted (id INT, \"embedding\" VECTOR(2))", tables);
        parser.parse("ALTER TABLE quoted MODIFY COLUMN \"embedding\" VECTOR(3)", tables);
        Table quoted = tables.forTable(new TableId("test_db", null, "quoted"));
        Assertions.assertEquals("VECTOR", quoted.columnWithName("embedding").typeName());
        Assertions.assertEquals(3, quoted.columnWithName("embedding").length());

        // A VECTOR column next to a column named vector that is used in an expression.
        parser.parse("CREATE TABLE mixed (vector INT, v VECTOR(2), CHECK (vector > 0))", tables);
        Table mixedTable = tables.forTable(new TableId("test_db", null, "mixed"));
        Assertions.assertEquals("INT", mixedTable.columnWithName("vector").typeName());
        Assertions.assertEquals("VECTOR", mixedTable.columnWithName("v").typeName());
        Assertions.assertEquals(2, mixedTable.columnWithName("v").length());
    }

    /**
     * ALTER schema events must expose the stored VECTOR byte width rather than its declared
     * dimension, while retaining the original source type for downstream schema consumers.
     */
    @Test
    void testAlterAddVectorColumnMapsToBytesOfStoredLength() {
        MySqlSourceConfigFactory factory = new MySqlSourceConfigFactory();
        factory.hostname("localhost");
        factory.username("test");
        factory.password("test");
        CustomMySqlAntlrDdlParser parser =
                new CustomMySqlAntlrDdlParser(factory.create(0).getDbzConnectorConfig());
        parser.setCurrentDatabase("test_db");

        parser.parse(
                "ALTER TABLE products ADD COLUMN f_vector VECTOR /* dimension */ (4)",
                new Tables());

        List<AlterTableColumnEvent> events = parser.getAndClearParsedColumnEvents();
        Assertions.assertEquals(1, events.size());
        Column added = ((AlterTableAddColumnEvent) events.get(0)).getColumn();
        Assertions.assertEquals(PrimitiveByteArrayType.INSTANCE, added.getDataType());
        Assertions.assertEquals(16L, added.getColumnLength());
        Assertions.assertEquals("VECTOR(4)", added.getSourceType());

        parser.parse("ALTER TABLE products ADD COLUMN \"embedding\" VECTOR(2)", new Tables());
        events = parser.getAndClearParsedColumnEvents();
        Assertions.assertEquals(1, events.size());
        Column quoted = ((AlterTableAddColumnEvent) events.get(0)).getColumn();
        Assertions.assertEquals("embedding", quoted.getName());
        Assertions.assertEquals(PrimitiveByteArrayType.INSTANCE, quoted.getDataType());
        Assertions.assertEquals(8L, quoted.getColumnLength());
    }

    @Test
    void testParseAlterTableCommentEvent() {
        CustomMySqlAntlrDdlParser parser = new CustomMySqlAntlrDdlParser(null);

        parser.setCurrentDatabase("test_db");
        parser.parse("ALTER TABLE products COMMENT = 'Product catalog table'", new Tables());

        List<AlterTableEvent> events = parser.getAndClearParsedEvents();
        Assertions.assertEquals(1, events.size());
        Assertions.assertTrue(events.get(0) instanceof AlterTableCommentEvent);
        AlterTableCommentEvent event = (AlterTableCommentEvent) events.get(0);
        Assertions.assertEquals("Product catalog table", event.getNewComment());
    }

    /**
     * Regression test for <a href="https://github.com/apache/seatunnel/issues/12354">#12354</a>.
     *
     * <p>Debezium reports the bare type name for {@code SET} / {@code ENUM} and keeps the option
     * list on the column, but the base {@code getSourceColumnTypeWithLengthScale} renders the
     * bookkeeping length as {@code SET(5)} / {@code ENUM(1)}. That string is what {@code
     * org.apache.seatunnel.api.table.catalog.Column#getSourceType()} exposes, and {@code
     * MysqlCreateTableSqlBuilder} emits it verbatim into generated auto-create DDL, which MySQL
     * rejects. The option list therefore has to survive as part of the rebuilt type expression, and
     * the column length must not stay on the bookkeeping value either, since a sink that rebuilds
     * the type from the length would create an undersized column.
     */
    @Test
    void testParseAlterTableAddSetAndEnumColumnKeepsOptionList() {
        MySqlSourceConfigFactory factory = new MySqlSourceConfigFactory();
        factory.hostname("localhost");
        factory.username("test");
        factory.password("test");
        CustomMySqlAntlrDdlParser parser =
                new CustomMySqlAntlrDdlParser(factory.create(0).getDbzConnectorConfig());
        parser.setCurrentDatabase("test_db");
        parser.parse(
                "ALTER TABLE products ADD COLUMN c_set SET('a','b','c') NULL, "
                        + "ADD COLUMN c_enum ENUM('x','y') NULL, "
                        + "ADD COLUMN c_enum_multi ENUM('active','inactive') NULL, "
                        + "ADD COLUMN c_set_single SET('only') NULL, "
                        + "ADD COLUMN c_set_escaped SET('a,b','it''s') NULL, "
                        + "ADD COLUMN c_enum_charset ENUM('x','y') CHARACTER SET utf8mb4 NULL",
                new Tables());

        List<AlterTableColumnEvent> events = parser.getAndClearParsedColumnEvents();
        Assertions.assertEquals(6, events.size());

        Column setColumn = ((AlterTableAddColumnEvent) events.get(0)).getColumn();
        Assertions.assertEquals("c_set", setColumn.getName());
        Assertions.assertEquals("SET('a','b','c')", setColumn.getSourceType());
        Assertions.assertEquals(BasicType.STRING_TYPE, setColumn.getDataType());
        // The longest value of this SET is "a,b,c": three members plus two separators.
        Assertions.assertEquals(5L, setColumn.getColumnLength());

        Column enumColumn = ((AlterTableAddColumnEvent) events.get(1)).getColumn();
        Assertions.assertEquals("c_enum", enumColumn.getName());
        Assertions.assertEquals("ENUM('x','y')", enumColumn.getSourceType());
        Assertions.assertEquals(BasicType.STRING_TYPE, enumColumn.getDataType());
        Assertions.assertEquals(1L, enumColumn.getColumnLength());

        // Multi-character members are the case where the real length and Debezium's bookkeeping
        // count (options * 2 - 1 for SET, 1 for ENUM) differ, so the length assertion below only
        // passes for the right reason with members like these.
        Column multiEnumColumn = ((AlterTableAddColumnEvent) events.get(2)).getColumn();
        Assertions.assertEquals("c_enum_multi", multiEnumColumn.getName());
        Assertions.assertEquals("ENUM('active','inactive')", multiEnumColumn.getSourceType());
        Assertions.assertEquals(BasicType.STRING_TYPE, multiEnumColumn.getDataType());
        Assertions.assertEquals(8L, multiEnumColumn.getColumnLength());

        // A single-option SET would also look plausible with a wrong fallback: its bookkeeping
        // length is 1, not the four characters of its only member.
        Column singleSetColumn = ((AlterTableAddColumnEvent) events.get(3)).getColumn();
        Assertions.assertEquals("c_set_single", singleSetColumn.getName());
        Assertions.assertEquals("SET('only')", singleSetColumn.getSourceType());
        Assertions.assertEquals(4L, singleSetColumn.getColumnLength());

        // The option list is re-emitted verbatim, so an embedded comma and an escaped quote have to
        // round-trip exactly; the stored length counts the unescaped members plus the separator.
        Column escapedSetColumn = ((AlterTableAddColumnEvent) events.get(4)).getColumn();
        Assertions.assertEquals("c_set_escaped", escapedSetColumn.getName());
        Assertions.assertEquals("SET('a,b','it''s')", escapedSetColumn.getSourceType());
        Assertions.assertEquals(BasicType.STRING_TYPE, escapedSetColumn.getDataType());
        Assertions.assertEquals(8L, escapedSetColumn.getColumnLength());

        // The rebuilt expression carries the option list only: a CHARACTER SET clause on the
        // source column is not part of it. Pinned here so the behaviour is explicit rather than
        // accidental; the sink then applies its own default charset for the added column.
        Column charsetEnumColumn = ((AlterTableAddColumnEvent) events.get(5)).getColumn();
        Assertions.assertEquals("c_enum_charset", charsetEnumColumn.getName());
        Assertions.assertEquals("ENUM('x','y')", charsetEnumColumn.getSourceType());
        Assertions.assertEquals(1L, charsetEnumColumn.getColumnLength());
    }

    /**
     * Same regression as {@link #testParseAlterTableAddSetAndEnumColumnKeepsOptionList()}, reached
     * through the other two DDL forms that share {@code toSeatunnelColumnWithFullTypeInfo}: {@code
     * MODIFY COLUMN} and {@code CHANGE COLUMN}. {@code CHANGE} additionally renames the column, so
     * the rebuilt type has to survive that too. A length-bearing type is kept in the same statement
     * to pin the fallback to the base implementation.
     */
    @Test
    void testParseAlterTableModifyAndChangeSetAndEnumColumnKeepOptionList() {
        MySqlSourceConfigFactory factory = new MySqlSourceConfigFactory();
        factory.hostname("localhost");
        factory.username("test");
        factory.password("test");
        CustomMySqlAntlrDdlParser parser =
                new CustomMySqlAntlrDdlParser(factory.create(0).getDbzConnectorConfig());
        parser.setCurrentDatabase("test_db");
        parser.parse(
                "ALTER TABLE products MODIFY COLUMN c_set SET('a','b','c') NULL, "
                        + "CHANGE COLUMN c_enum_src c_enum ENUM('x','y') NULL, "
                        + "MODIFY COLUMN c_varchar VARCHAR(64) NULL",
                new Tables());

        List<AlterTableColumnEvent> events = parser.getAndClearParsedColumnEvents();
        Assertions.assertEquals(3, events.size());

        Column modifiedColumn = ((AlterTableModifyColumnEvent) events.get(0)).getColumn();
        Assertions.assertEquals("c_set", modifiedColumn.getName());
        Assertions.assertEquals("SET('a','b','c')", modifiedColumn.getSourceType());
        Assertions.assertEquals(BasicType.STRING_TYPE, modifiedColumn.getDataType());

        AlterTableChangeColumnEvent changeColumnEvent = (AlterTableChangeColumnEvent) events.get(1);
        Assertions.assertEquals("c_enum_src", changeColumnEvent.getOldColumn());
        Column renamedColumn = changeColumnEvent.getColumn();
        Assertions.assertEquals("c_enum", renamedColumn.getName());
        Assertions.assertEquals("ENUM('x','y')", renamedColumn.getSourceType());
        Assertions.assertEquals(BasicType.STRING_TYPE, renamedColumn.getDataType());

        Column varcharColumn = ((AlterTableModifyColumnEvent) events.get(2)).getColumn();
        Assertions.assertEquals("c_varchar", varcharColumn.getName());
        Assertions.assertEquals("VARCHAR(64)", varcharColumn.getSourceType());
    }

    /**
     * {@code RENAME COLUMN} keeps the column definition, so the event carries only the new name and
     * the resolver completes the definition from the table. Without the event, the change records
     * carry a column the schema does not have, and its values are lost.
     */
    @Test
    void testParseAlterTableRenameColumn() {
        List<AlterTableColumnEvent> events =
                parseColumnEvents(
                        "ALTER TABLE products RENAME COLUMN c_name TO c_full_name, "
                                + "ADD COLUMN c_note VARCHAR(32) NULL");
        Assertions.assertEquals(2, events.size());

        AlterTableChangeColumnEvent renameEvent = (AlterTableChangeColumnEvent) events.get(0);
        Assertions.assertEquals("c_name", renameEvent.getOldColumn());
        Assertions.assertEquals("c_full_name", renameEvent.getColumn().getName());
        Assertions.assertNull(renameEvent.getColumn().getDataType());
        Assertions.assertFalse(renameEvent.isFirst());
        Assertions.assertNull(renameEvent.getAfterColumn());

        Assertions.assertEquals(
                "c_note", ((AlterTableAddColumnEvent) events.get(1)).getColumn().getName());
    }

    /**
     * Column names are case-insensitive in MySQL, and Debezium keeps the name of a column that a
     * rename changes only in case, so the schema keeps it as well.
     */
    @Test
    void testParseAlterTableRenameColumnOnlyInCaseHasNoEvent() {
        Assertions.assertTrue(
                parseColumnEvents("ALTER TABLE products RENAME COLUMN c_name TO C_NAME").isEmpty());
        Assertions.assertTrue(
                parseColumnEvents("ALTER TABLE products RENAME COLUMN c_name TO c_name").isEmpty());
    }

    private static List<AlterTableColumnEvent> parseColumnEvents(String ddl) {
        MySqlSourceConfigFactory factory = new MySqlSourceConfigFactory();
        factory.hostname("localhost");
        factory.username("test");
        factory.password("test");
        CustomMySqlAntlrDdlParser parser =
                new CustomMySqlAntlrDdlParser(factory.create(0).getDbzConnectorConfig());
        parser.setCurrentDatabase("test_db");
        parser.parse(ddl, new Tables());
        return parser.getAndClearParsedColumnEvents();
    }

    @Test
    void testParsePropagatesDdlErrors() {
        CustomMySqlAntlrDdlParser parser = new ParserWithTreeWalkError();

        Assertions.assertThrows(
                ParsingException.class,
                () ->
                        parser.parse(
                                "ALTER TABLE products COMMENT = 'Product catalog table'",
                                new Tables()));
    }

    private static class ParserWithTreeWalkError extends CustomMySqlAntlrDdlParser {
        private ParserWithTreeWalkError() {
            super(null);
        }

        @Override
        protected AntlrDdlParserListener createParseTreeWalkerListener() {
            return new ListenerWithError();
        }
    }

    private static class ListenerWithError extends MySqlParserBaseListener
            implements AntlrDdlParserListener {
        private final Collection<ParsingException> errors =
                Collections.singletonList(new ParsingException(null, "listener failure"));

        @Override
        public Collection<ParsingException> getErrors() {
            return errors;
        }
    }
}
