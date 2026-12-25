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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.snowflake;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcConnectionConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.JdbcOutputFormat;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.JdbcOutputFormatBuilder;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.SimpleJdbcConnectionProvider;
import org.apache.seatunnel.connectors.seatunnel.jdbc.sink.JdbcSink;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.Collections;

/**
 * Verifies generated Snowflake JSON expressions and user-controlled text and VARIANT bindings
 * through sink construction and the JDBC statement preparation path.
 */
class SnowflakeDialectTest {

    private final SnowflakeDialect dialect = new SnowflakeDialect();

    private final TableSchema schemaWithJson =
            TableSchema.builder()
                    .column(PhysicalColumn.of("id", BasicType.LONG_TYPE, 20L, 0, false, null, ""))
                    .column(
                            PhysicalColumn.of(
                                    "payload", BasicType.JSON_TYPE, null, null, true, null, ""))
                    .build();

    @Test
    void generatedStatementsWrapJsonFieldsOnly() {
        Assertions.assertEquals(
                "INSERT INTO db.t (id, payload) SELECT :id, PARSE_JSON(:payload)",
                dialect.getInsertIntoStatement("db", "t", schemaWithJson));
        Assertions.assertEquals(
                "UPDATE db.t SET payload = PARSE_JSON(:payload) WHERE id = :id",
                dialect.getUpdateStatement("db", "t", schemaWithJson, new String[] {"id"}, false));
    }

    @Test
    void customQueryControlsTextAndVariantDestinations() throws Exception {
        // An input schema cannot tell whether each destination is VARCHAR or VARIANT.
        TableSchema twoDocuments =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "payload", BasicType.JSON_TYPE, null, null, true, null, ""))
                        .column(
                                PhysicalColumn.of(
                                        "copy", BasicType.JSON_TYPE, null, null, true, null, ""))
                        .build();
        assertCustomStatement(twoDocuments, "INSERT INTO t (raw1, raw2) VALUES (?, ?)");
        assertCustomStatement(twoDocuments, "INSERT INTO t (raw, doc) SELECT ?, PARSE_JSON(?)");
        assertCustomStatement(
                schemaWithJson, "INSERT INTO t (id, payload) SELECT ?, parse_json(?)");
        TableSchema text =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "name", BasicType.STRING_TYPE, 64L, 0, true, null, ""))
                        .build();
        assertCustomStatement(text, "INSERT INTO t (name) VALUES (?)");
    }

    private void assertCustomStatement(TableSchema schema, String sql) throws Exception {
        JdbcSinkConfig config =
                JdbcSinkConfig.builder()
                        .jdbcConnectionConfig(
                                JdbcConnectionConfig.builder()
                                        .driverName("java.sql.Driver")
                                        .build())
                        .simpleSql(sql)
                        .build();
        CatalogTable table =
                CatalogTable.of(
                        TableIdentifier.of("snowflake", "db", null, "t"),
                        schema,
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "");
        Assertions.assertDoesNotThrow(
                () ->
                        new JdbcSink(
                                ReadonlyConfig.fromMap(Collections.emptyMap()),
                                config,
                                dialect,
                                null,
                                null,
                                table));
        SimpleJdbcConnectionProvider provider = Mockito.mock(SimpleJdbcConnectionProvider.class);
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(provider.getOrEstablishConnection()).thenReturn(connection);
        Mockito.when(provider.getConnection()).thenReturn(connection);
        Mockito.when(connection.prepareStatement(sql))
                .thenReturn(Mockito.mock(PreparedStatement.class));
        JdbcOutputFormat output =
                new JdbcOutputFormatBuilder(dialect, provider, config, schema, null).build();
        output.open();
        try {
            Mockito.verify(connection).prepareStatement(sql);
        } finally {
            output.close();
        }
    }
}
