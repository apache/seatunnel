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
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfigFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import io.debezium.relational.Tables;

import java.util.List;
import java.util.Locale;

/**
 * Verifies that the MySQL-CDC DDL parser reads the type of an added column independently of the JVM
 * default locale.
 *
 * <p>The type name of a parsed column is matched against the SeaTunnel type constants, and the
 * conversion of the name to upper case has to happen with {@link Locale#ROOT}: in a Turkish or
 * Azerbaijani locale a lower-case "i" is upper-cased to a dotted "I", so the type name of {@code
 * ADD COLUMN id int} arrives at the converter as "INT" with a dotted I. The conversion then no
 * longer matches the {@code INT} constant, and the schema change is dropped instead of being
 * applied to the rows that follow it.
 */
@ResourceLock("java.util.Locale")
public class CustomColumnDefinitionParserListenerLocaleTest {

    @Test
    public void testAddColumnTypeIsIndependentOfDefaultLocale() {
        for (String languageTag : new String[] {"tr-TR", "az-AZ"}) {
            Locale defaultLocale = Locale.getDefault();
            Locale displayLocale = Locale.getDefault(Locale.Category.DISPLAY);
            Locale formatLocale = Locale.getDefault(Locale.Category.FORMAT);
            try {
                Locale.setDefault(Locale.forLanguageTag(languageTag));

                List<AlterTableColumnEvent> events =
                        parseColumnEvents("ALTER TABLE t ADD COLUMN id int");

                // The schema change has to be reported, not skipped: a dropped event loses the new
                // column for every row that follows it.
                Assertions.assertEquals(1, events.size());
                Assertions.assertTrue(events.get(0) instanceof AlterTableAddColumnEvent);

                Column column = ((AlterTableAddColumnEvent) events.get(0)).getColumn();
                Assertions.assertEquals("id", column.getName());
                Assertions.assertEquals(BasicType.INT_TYPE, column.getDataType());
                // The source type carries the length, so it is matched by its prefix. A locale
                // dependent conversion would produce a dotted "I" here and fail the assertion.
                Assertions.assertTrue(
                        column.getSourceType().startsWith("INT"),
                        "Expected an INT source type but got " + column.getSourceType());
            } finally {
                Locale.setDefault(defaultLocale);
                Locale.setDefault(Locale.Category.DISPLAY, displayLocale);
                Locale.setDefault(Locale.Category.FORMAT, formatLocale);
            }
        }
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
}
